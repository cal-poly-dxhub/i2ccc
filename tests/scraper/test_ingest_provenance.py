import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError

from i2cc_scraper.aws.s3store import file_id


INGEST_DIR = Path(__file__).resolve().parents[2] / "src" / "ingest"
BUCKET = "ingest-inputs"
DOCUMENT_KEY = "google_drive/media"
MEDIA_PREFIX = f"i2cc-scraper/{DOCUMENT_KEY}/aaaaaaaaaaaa/"
SOURCE_URL = "https://drive.google.com/open?id=media"


def load_processor(path):
    spec = importlib.util.spec_from_file_location("test_" + path.replace("/", "_"), INGEST_DIR / path)
    processor = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(processor)
    return processor


@pytest.fixture
def s3(aws_backend, monkeypatch):
    monkeypatch.setenv("PROCESSED_FILES_TABLE", "processed")
    monkeypatch.delenv("SCRAPER_PREFIX", raising=False)
    monkeypatch.delenv("LOCK_TABLE", raising=False)
    monkeypatch.syspath_prepend(str(INGEST_DIR))
    monkeypatch.syspath_prepend(str(INGEST_DIR / "shared_utils"))
    aws_backend.s3.create_bucket(Bucket=BUCKET)
    return aws_backend.s3


@pytest.fixture
def vector_writer(monkeypatch):
    writer = SimpleNamespace(
        bulk_add_to_opensearch=Mock(return_value=True),
        create_document=lambda **fields: fields,
    )
    embeddings = SimpleNamespace(embed_query=lambda passage: [0.2])
    monkeypatch.setitem(sys.modules, "opensearch_utils", writer)
    monkeypatch.setitem(sys.modules, "langchain_aws", SimpleNamespace(BedrockEmbeddings=lambda **kwargs: embeddings))
    return writer.bulk_add_to_opensearch


@pytest.fixture
def audio(s3, vector_writer, monkeypatch):
    monkeypatch.setitem(sys.modules, "llm_interface", SimpleNamespace(generate_response=Mock()))
    processor = load_processor("audio/process_podcast.py")
    monkeypatch.setattr(processor, "add_speaker_labels", lambda _: [("[spk_0] Hello", 2.25, 3.5)])
    monkeypatch.setattr(processor, "identify_speakers", lambda _: {
        "speakers": [{"speakerId": "spk_0", "fullName": "A", "bio": "B"}],
    })
    return processor


@pytest.fixture
def video(s3, vector_writer, monkeypatch):
    processor = load_processor("video/add_video.py")
    monkeypatch.setitem(sys.modules, "add_video", processor)
    for name, symbol in (
        ("chunker", "chunk_transcriptions"),
        ("detect_scenes", "run_scenedetect"),
        ("ocr_scene_processor", "process_scenes_with_ocr_async"),
        ("transcript_splitter", "process_video_scenes_and_transcription"),
    ):
        monkeypatch.setitem(sys.modules, name, SimpleNamespace(**{symbol: Mock()}))
    return load_processor("video/main.py")


@pytest.fixture
def text(s3, vector_writer):
    return load_processor("text/text_lambda.py")


@pytest.fixture
def pdf(s3, vector_writer, monkeypatch):
    for name, symbols in (
        ("aws_utils", ("extract_textract_data", "generate_embedding")),
        ("table_tools", ("extract_table_content", "get_table_base64_from_pdf")),
        ("textractor.data.text_linearization_config", ("TextLinearizationConfig",)),
    ):
        monkeypatch.setitem(sys.modules, name, SimpleNamespace(**{symbol: Mock() for symbol in symbols}))
    return load_processor("pdf/main.py")


def put_media(s3, key, **metadata):
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"media", ContentType="video/mp4", Metadata=metadata)
    return f"s3://{BUCKET}/{key}"


def scraper_metadata(key):
    return {"scraper-key": DOCUMENT_KEY, "scraper-file-id": file_id(key), "source-url": SOURCE_URL}


def test_audio_writes_scraper_ids_and_source_url_at_the_top_level(s3, audio, vector_writer):
    key = MEDIA_PREFIX + "Talk.mp3"
    original_metadata = {**scraper_metadata(key), "member-content": "false", "url": "old field"}
    uri = put_media(s3, key, **original_metadata)
    assert audio.process_transcript_and_add_to_opensearch("transcript.json", uri, audio.get_s3_metadata(uri))

    indexed = vector_writer.call_args.args[0][0]["metadata"]
    assert indexed["scraper-key"] == DOCUMENT_KEY
    assert indexed["scraper-file-id"] == file_id(key)
    assert indexed["source-url"] == SOURCE_URL
    assert indexed["member-content"] == "false"
    assert (indexed["start_time"], indexed["end_time"]) == (2.25, 3.5)
    assert "url" not in indexed


def test_audio_still_accepts_a_standalone_source_url(audio, vector_writer):
    assert audio.process_transcript_and_add_to_opensearch("transcript.json", f"s3://{BUCKET}/other.mp3", SOURCE_URL)
    indexed = vector_writer.call_args.args[0][0]["metadata"]
    assert indexed["source-url"] == SOURCE_URL
    assert "scraper-file-id" not in indexed


@pytest.mark.parametrize("processor", ["audio", "video", "text", "pdf"])
def test_scraper_inputs_require_object_metadata(request, s3, processor):
    read_metadata = request.getfixturevalue(processor).get_s3_metadata
    with pytest.raises(ClientError):
        read_metadata(f"s3://{BUCKET}/{MEDIA_PREFIX}missing.mp4")
    uri = put_media(s3, MEDIA_PREFIX + "untagged.mp4")
    with pytest.raises(ValueError, match="Missing scraper identifiers"):
        read_metadata(uri)

    tagged_key = MEDIA_PREFIX + "tagged.mp4"
    assert read_metadata(put_media(s3, tagged_key, **scraper_metadata(tagged_key))) == scraper_metadata(tagged_key)

    assert read_metadata(put_media(s3, "other/untagged.mp4")) == {}
    assert read_metadata(f"s3://{BUCKET}/other/missing.mp4") == {}


def test_split_video_preserves_original_and_part_ids_and_offsets(s3, video, vector_writer, monkeypatch, tmp_path):
    chunker = load_processor("video_chunker/chunk_video.py")
    original_key = MEDIA_PREFIX + "Talk.mp4"
    source_metadata = {**scraper_metadata(original_key), "relative-start-time": "10.5", "member-content": "false"}
    original_uri = put_media(s3, original_key, **source_metadata)
    monkeypatch.setattr(chunker, "get_video_duration", lambda path: 3_601.5)
    monkeypatch.setattr(chunker, "create_video_chunk", lambda src, dest, start, duration: Path(dest).write_bytes(b"part"))

    etag = s3.head_object(Bucket=BUCKET, Key=original_key)["ETag"]
    result = chunker.lambda_handler({"s3_uri": original_uri, "file_size_bytes": 3 * 1024**3, "etag": etag}, None)
    first, second = result["chunks"]
    assert result["original_deleted"] is True
    with pytest.raises(ClientError):
        s3.head_object(Bucket=BUCKET, Key=original_key)

    for part in result["chunks"]:
        head = s3.head_object(Bucket=BUCKET, Key=part["key"])
        assert head["ContentType"] == "video/mp4"
        assert part["etag"] == head["ETag"]
        assert head["Metadata"] == {
            **source_metadata,
            "scraper-file-id": file_id(part["key"]),
            "scraper-parent-file-id": file_id(original_key),
            "scraper-parent-parts": "2",
            "relative-start-time": str(10.5 + part["start_time"]),
        }
    assert len({file_id(original_key), file_id(first["key"]), file_id(second["key"])}) == 3

    scenes = tmp_path / "scenes.json"
    scenes.write_text(json.dumps([{
        "scene_file": "Talk_chunk_002-Scene-1-1.jpg",
        "start_time": 1.0,
        "end_time": 2.5,
        "ocr_text": "Slide content",
        "transcription_chunks": ["Spoken content"],
    }]))
    part_uri = second["s3_uri"]
    metadata = video.get_s3_metadata(part_uri)
    assert video.process_video_data_and_add_to_opensearch(str(scenes), True, "", part_uri, metadata)
    indexed = vector_writer.call_args.args[0]
    assert len(indexed) == 2
    for document in indexed:
        fields = document["metadata"]
        assert fields["scraper-parent-file-id"] == file_id(original_key)
        assert fields["scraper-file-id"] == file_id(second["key"])
        assert fields["scraper-key"] == DOCUMENT_KEY
        assert fields["source-url"] == SOURCE_URL
        assert (fields["start_time"], fields["end_time"]) == (1812.25, 1813.75)


def test_chunker_keeps_scraper_original_when_identifiers_are_missing(s3):
    chunker = load_processor("video_chunker/chunk_video.py")
    original_key = MEDIA_PREFIX + "Untagged.mp4"
    uri = put_media(s3, original_key, **{"scraper-key": DOCUMENT_KEY})
    with pytest.raises(ValueError, match="Missing scraper identifiers"):
        chunker.lambda_handler({"s3_uri": uri, "file_size_bytes": 1}, None)
    keys = s3.list_objects_v2(Bucket=BUCKET)["Contents"]
    assert [entry["Key"] for entry in keys] == [original_key]
