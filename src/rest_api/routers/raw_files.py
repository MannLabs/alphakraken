"""Raw file endpoints."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query

from rest_api.query_params import Pagination, RawFileQuery
from shared.api.api_responses import Page, RawFileResponse
from shared.api.queries import get_raw_files_with_metrics

router = APIRouter(prefix="/raw_files")


@router.get("/")
def list_raw_files(
    where: RawFileQuery,
    page: Annotated[Pagination, Depends()],
    *,
    include_metrics: Annotated[
        bool, Query(description="Include flattened metrics for each raw file")
    ] = True,
    include_file_info: Annotated[
        bool,
        Query(
            description="Include the file_info mapping for each raw file; its paths are relative to backup_path"
        ),
    ] = False,
) -> Page[RawFileResponse]:
    """List raw files with optional filtering, including flattened metrics."""
    data, total = get_raw_files_with_metrics(
        where,
        limit=page.limit,
        offset=page.offset,
        include_metrics=include_metrics,
        include_file_info=include_file_info,
    )

    return Page[RawFileResponse](
        total=total,
        offset=page.offset,
        limit=page.limit,
        data=[RawFileResponse.of_item(item) for item in data],
    )
