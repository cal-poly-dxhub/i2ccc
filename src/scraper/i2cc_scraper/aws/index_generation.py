import re
from typing import Callable

REBUILD_NAME = re.compile(r'.+-rebuild-[0-9a-f]{32}')
GENERATION_FIELD = 'i2cc_index_generation'
COMPLETED_FIELD = 'i2cc_index_rebuild_completed'


def has_rebuild_evidence(search, index: str, *, check: Callable[[], None]) -> bool:
    if not REBUILD_NAME.fullmatch(index):
        return False
    check()
    response = search.indices.get_mapping(index=index)
    metadata = response.get(index, {}).get('mappings', {}).get('_meta', {})
    if metadata.get(GENERATION_FIELD) != index:
        raise RuntimeError(f'Index {index} is missing its rebuild generation evidence')
    if metadata.get(COMPLETED_FIELD) != index:
        raise RuntimeError(f'Index {index} is still awaiting completion of its rebuild')
    return True
