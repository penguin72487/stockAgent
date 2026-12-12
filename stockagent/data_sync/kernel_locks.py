"""Pure Linux lock identity parsing shared by owners and observers."""


def whole_file_locks(lock_rows: str, device: tuple[int, int], inode: int):
    """Observe shared and exclusive locks without treating a waiter as a holder."""
    for line in lock_rows.splitlines():
        fields = line.split()
        waiting = fields[1:2] == ['->']
        if waiting:
            del fields[1]
        if (len(fields) != 8 or fields[1] not in {'FLOCK', 'POSIX'} or fields[2] != 'ADVISORY'
                or fields[3] not in {'READ', 'WRITE'} or fields[6:] != ['0', 'EOF']):
            continue
        try:
            major, minor, observed_inode = fields[5].split(':')
            pid = int(fields[4])
            if pid > 0 and (int(major, 16), int(minor, 16), int(observed_inode)) == (*device, inode):
                yield fields[1], fields[3], pid, waiting
        except ValueError:
            continue


def exclusive_flock_owner(lock_rows: str, device: tuple[int, int], inode: int) -> int | None:
    """Resolve only one exclusive flock for the exact registered owner inode."""
    matches = [pid for kind, mode, pid, waiting in whole_file_locks(lock_rows, device, inode)
               if not waiting and kind == 'FLOCK' and mode == 'WRITE']
    return matches[0] if len(matches) == 1 else None
