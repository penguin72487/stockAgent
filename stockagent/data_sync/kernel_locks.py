"""Pure Linux lock identity parsing shared by owners and observers."""


def exclusive_flock_owner(lock_rows: str, device: tuple[int, int], inode: int) -> int | None:
    """Resolve only one exclusive flock for the exact registered owner inode."""
    matches = []
    for line in lock_rows.splitlines():
        fields = line.split()
        if len(fields) != 8 or fields[1:4] != ['FLOCK', 'ADVISORY', 'WRITE'] or fields[6:] != ['0', 'EOF']:
            continue
        try:
            major, minor, observed_inode = fields[5].split(':')
            owner = int(fields[4])
            if (int(major, 16), int(minor, 16), int(observed_inode)) == (*device, inode) and owner > 0:
                matches.append(owner)
        except (ValueError, TypeError):
            continue
    return matches[0] if len(matches) == 1 else None
