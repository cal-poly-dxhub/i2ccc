import os

from textractor import Textractor
from textractor.data.constants import TextractFeatures

REGION_NAME = os.getenv("AWS_REGION")


def extract_textract_data(s3, s3_file, artifact_bucket):
    """Extract structured text data using Textract."""

    extractor = Textractor(region_name=REGION_NAME)

    file_name = os.path.splitext(s3_file)[0]
    output_path = f"s3://{artifact_bucket}/textract-output/{file_name}/" if artifact_bucket else ""

    document = extractor.start_document_analysis(
        file_source=s3_file,
        features=[TextractFeatures.LAYOUT, TextractFeatures.TABLES],
        save_image=False,
        s3_output_path=output_path,
    )

    print("Document analysis started... ")

    # Download pdf from s3
    local_pdf_path = f"/tmp/{os.path.basename(file_name)}"
    download_from_s3(s3, s3_file, local_pdf_path)

    return document, local_pdf_path


def download_from_s3(s3, s3_path, local_path):
    s3_bucket, s3_key = s3_path.replace("s3://", "").split("/", 1)
    s3.download_file(s3_bucket, s3_key, local_path)
