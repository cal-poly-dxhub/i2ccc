from collections.abc import Mapping


def has_complete_video_parts(original: str, counts: Mapping[str, str | None]) -> bool:
    stem, dot, suffix = original.rpartition('.')
    if not counts or suffix.lower() not in ('mp4', 'webm'):
        return False
    count = len(counts)
    return all(counts.get(f'{stem}_chunk_{number:03d}{dot}{suffix}') == str(count)
               for number in range(1, count + 1))
