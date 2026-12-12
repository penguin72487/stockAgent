"""Compile the read-only Windows capacity probe; no mount or provider changes."""
import argparse
from stockagent.data_sync.workspace_native_probe import install


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true', required=True)
    parser.parse_args()
    result = install()
    print({'state': 'native_probe_installed', 'source_sha256': result['source_sha256']})


if __name__ == '__main__':
    main()
