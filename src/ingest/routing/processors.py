"""Ingest routes by final file extension, after any collector conversion."""

PROCESSORS = {
    **dict.fromkeys(("mp4", "webm"), "process-video"),
    **dict.fromkeys(("mp3", "wav", "flac", "m4a"), "process-audio"),
    **dict.fromkeys(("txt", "vtt"), "process-text"),
    "pdf": "process-pdf",
}
