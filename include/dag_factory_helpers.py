def build_load_manifest(keys: list[str] | None) -> dict[str, object]:
    filtered_keys = sorted(key for key in keys or [] if not key.endswith("/"))
    return {
        "file_count": len(filtered_keys),
        "files": filtered_keys,
    }
