"""A class for preventing more than one operation from simultaneously modifying backups."""

import os
from pathlib import Path
import argparse
import logging

import lib.exceptions as exc
import lib.filesystem as fs


logger = logging.getLogger()


class Backup_Lock:
    """
    Lock out other Vintage Backup instances from accessing the same backup location.

    This class should be used as a context manager like so:
    ```
    with Lock_File(backup_path, "backup"):
        # Code that uses backup path
    ```
    """

    def __init__(self, backup_location: Path, operation: str) -> None:
        """
        Set up the lock.

        Arguments:
            backup_location: Folder containing all dated backups
            operation: Action that Vintage Bakup is performing while the backup location is locked
        """
        self.lock_file_path = backup_location/"vintagebackup.lock"
        self.pid = str(os.getpid())
        self.operation = operation

    def __enter__(self) -> None:
        """
        Attempt to take possession of the file lock.

        Raises:
            ConcurrencyError: If acquiring the lock is unsuccessful.
        """
        while not self.acquire_lock():
            try:
                other_pid, other_operation = self.read_lock_data()
            except FileNotFoundError:
                continue

            raise exc.ConcurrencyError(
                f"Vintage Backup is already running {other_operation} on "
                f"{self.lock_file_path.parent} (PID {other_pid})")

    def __exit__(self, *_: object) -> None:
        """Release the file lock."""
        self.release_lock()

    def acquire_lock(self) -> bool:
        """
        Attempt to create the lock file.

        Returns:
            bool: Whether locking was successful.
        """
        try:
            self.create_lock()
            return True
        except FileExistsError:
            return False

    def release_lock(self) -> None:
        """Delete the lock file."""
        self.lock_file_path.unlink()

    def create_lock(self) -> None:
        """Write PID and operation to the lock file."""
        with self.lock_file_path.open("x", encoding="utf8") as lock_file:
            lock_file.write(f"{self.pid}\n")
            lock_file.write(f"{self.operation}\n")

    def read_lock_data(self) -> tuple[str, str]:
        """
        Get all data from lock file.

        Returns:
            tuple: The PID of the previous process and the operation it was performing.
        """
        with self.lock_file_path.open(encoding="utf8") as lock_file:
            pid = lock_file.readline().strip()
            operation = lock_file.readline().strip()
            return (pid, operation)


def delete_backup_lock(args: argparse.Namespace) -> None:
    """
    Delete a stale lock leftover from an incomplete Vintage Backup run.

    Raises:
        CommandLineError: If there is no lock in the backup folder, the backup folder was not
            specified, or the backup folder does not exist.
    """
    backup_folder = fs.get_existing_path(args.backup_folder, "backup folder")
    stale_lock = Backup_Lock(backup_folder, "stale lock deletion")
    try:
        logger.info("Manually removing lock from %s", backup_folder)
        stale_lock.release_lock()
    except FileNotFoundError:
        raise exc.CommandLineError(f"There is no lock file in {backup_folder}") from None
