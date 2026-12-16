"""Functions for creating histories of backed up files."""

import argparse
from pathlib import Path
import filecmp
import shutil

import lib.recovery as recover
import lib.filesystem as fs
import lib.backup_info as info
import lib.exceptions as exc
import lib.backup_utilities as util


def create_history(target_file: Path, backup_folder: Path) -> None:
    """
    Copy all unique versions of a backed up file to the current directory.

    Arguments:
        target_file: The user file for which a history will be made
        backup_folder: Location of all backups

    Raises:
        CommandLineError: If the source of backups cannot be found or if the target_file is not in
        the backed up directory.
    """
    user_folder = info.backup_source(backup_folder)
    if not user_folder:
        raise exc.CommandLineError(f"Could not find user folder for {backup_folder}")

    try:
        relative_target = target_file.relative_to(user_folder)
    except ValueError:
        raise exc.CommandLineError(
            f"{target_file} is not in the folder {user_folder} that is backed up to "
            f"{backup_folder}") from None

    history_files: list[Path] = []
    for backup in util.all_backups(backup_folder):
        backup_path = backup/relative_target
        if backup_path.is_file(follow_symlinks=False):
            history_files.append(backup_path)

    standard_index = 0
    while standard_index < len(history_files):
        check_index = standard_index + 1
        if check_index >= len(history_files):
            break

        standard = history_files[standard_index]
        check = history_files[check_index]

        are_hardlinked = standard.stat().st_ino == check.stat().st_ino
        if are_hardlinked or filecmp.cmp(standard, check, shallow=False):
            history_files.pop(check_index)
        else:
            standard_index += 1

    destination_folder = current_directory()
    for history_file in history_files:
        version_date = history_file.relative_to(backup_folder).parts[1]
        version_name = f"{history_file.stem} ({version_date}){history_file.suffix}"
        original_destination = destination_folder/version_name
        destination = fs.unique_path_name(original_destination)
        shutil.copy2(history_file, destination)


def current_directory() -> Path:
    """Return the current working directory."""
    return fs.absolute_path(Path())


def start_history_creation(args: argparse.Namespace) -> None:
    """
    Create a history of a file from backups.

    Arguments:
        args: Parsed command line options
    """
    target_file = fs.absolute_path(args.history)
    backup_folder = fs.get_existing_path(args.backup_folder, "backup folder")
    create_history(target_file, backup_folder)


def choose_history_target_from_backups(args: argparse.Namespace) -> None:
    """
    Choose what to recover from a list of everything backed up from a folder.

    Arguments:
        args: Parsed command line options
    """
    backup_folder = fs.get_existing_path(args.backup_folder, "backup folder")
    history_target = recover.choose_target_path_from_backups(args, "history", only_files=True)
    if history_target:
        create_history(history_target, backup_folder)
