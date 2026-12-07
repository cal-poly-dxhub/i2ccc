


@app.get("/sources")
def list_sources(
    limit: Annotated[int, Query(ge=1, le=50)] = 10,
    cursor: str | None = None,
):
    """Lists the sources that are available."""
    raise NotImplementedError


@app.get("/sources/<source_id>/documents")
def list_documents(source_id: str):
    raise NotImplementedError


class AddSourceRequest(BaseModel):
    url: HttpUrl
    crawl_depth: int

@app.post("/sources")
def add_source(request: AddSourceRequest):
    """Adds a source url to the database and starts a crawl over it."""
    item_type = get_item_type(request.url)
    if item_type is None:
        return {"message": "URL is not supported"}, 400

    crawl_source(request.url, request.crawl_depth)

    try:
        item = {
            "item_url": request.url,
            "title": request.url,
            "crawl_ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "item_status": "crawl_in_progress",
            "item_type": item_type,
            "list_key": "ROOT"
        }
        docs_table.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(item_url)",
            ReturnValuesOnConditionCheckFailure="ALL_OLD",
        )
        return item, 202
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            existing_item = err.response.get("Item", {})
            list_key = existing_item.get("list_key", {}).get("S")
            # Cannot add duplicate roots
            if list_key == "Root":
                return {"message": "URL Already exists"}, 409
            # Promote child page to a root and bring children with it
            # Recrawl up to crawl_depth to ensure content is up to date
            else:
                existing_item["list_key"] = "ROOT"
                docs_table.put_item(
                    Item=item,
                    ConditionExpression="attribute_not_exists(item_url)",
                    ReturnValuesOnConditionCheckFailure="ALL_OLD",
                )
                crawl_source(request.url, request.crawl_depth)
                return {"message": "Child URL promoted to root, starting recrawl"}, 202
            raise
    raise NotImplementedError





ADD SOURCE


@app.post("/sources/<source_id>/rerun")
def rerun_source(source_id: str):
    """Returns the Source, 202. Errors: 404 source_not_found, 409 crawl_in_progress or cleanup_in_progress."""
    raise NotImplementedError


@app.delete("/sources/<source_id>")
def delete_source(source_id: str):
    """Returns 202 (or 204). Errors: 404 source_not_found, 409 crawl_in_progress or cleanup_in_progress."""
    raise NotImplementedError
