"""Functions for recovering individual files and folders from backups."""

import logging
import shutil
import argparse
import enum
from pathlib import Path
from typing import cast

import lib.backup_utilities as util
from lib import backup_info
from lib import console
import lib.exceptions as exc
import lib.filesystem as fs

logger = logging.getLogger()


def search_backups(
        search_directory: Path,
        backup_folder: Path,
        *,
        missing_only: bool,
        operation: str,
        only_files: bool) -> Path | None:
    """
    Choose a path from among all backups for all items in the given directory.

    The user will pick from a list of all files and folders in search_directory that have ever been
    backed up.

    Arguments:
        search_directory: The directory from which backed up files and folders will be listed
        backup_folder: The backup destination
        missing_only: Whether to limit menu items to paths that don't exist in the user's folder.
        operation: The name of the operation that called for this search. This will be put into
            the user choice prompt "Which path for {operation}:".
        only_files: Only list files

    Returns:
        path: The path to a file or folder that will then be searched for among backups,
            or None if no backed up files are found in the search_directory.
    """
    target_relative_path = directory_relative_to_backup(search_directory, backup_folder)
    user_folder = backup_info.backup_source(backup_folder)
    user_folder = cast(Path, user_folder)

    def include(relative_path: Path) -> bool:
        if missing_only:
            return not (user_folder/relative_path).exists(follow_symlinks=False)
        else:
            return True

    all_paths: set[tuple[str, str]] = set()
    for backup in util.all_backups(backup_folder):
        backup_search_directory = backup/target_relative_path
        try:
            all_paths.update(
                (item.name, fs.classify_path(item))
                for item in backup_search_directory.iterdir() if include(item.relative_to(backup)))
        except FileNotFoundError:
            continue

    if not all_paths:
        logger.info("No backups found for the folder %s", search_directory)
        return None

    if only_files:
        all_paths = {(p, c) for p, c in all_paths if c == "File"}

    menu_list = sorted(all_paths)
    menu_choices = [f"{name} ({path_type})" for (name, path_type) in menu_list]
    choice = console.choose_from_menu(menu_choices, f"Which path for {operation}")

    return search_directory/menu_list[choice][0]


def directory_relative_to_backup(user_directory: Path, backup_folder: Path) -> Path:
    """
    Find a path to a user's folder relative to the backups folder.

    Arguments:
        user_directory: A directory from the user's data
        backup_folder: Folder containing all dated backups

    Returns:
        path: Path to a user's folder relative to the base user folder.

    Raises:
        CommandLineError: If the search_directory is not a directory
    """
    if not fs.is_real_directory(user_directory):
        raise exc.CommandLineError(f"The given search path is not a directory: {user_directory}")

    return path_relative_to_backups(user_directory, backup_folder)


def recover_path(recovery_path: Path, backup_location: Path, *, search: bool) -> None:
    """
    Decide which version of a file to restore to its previous location.

    The user will be presented with a list of backups that contain different versions of the file
    or folder. Any backup that contains a hard-linked copy of a file will be skipped. After the
    user selects a backup date, the file or folder from that backup will be copied to the
    corresponding location in the user's data. The copy from the backup will be renamed with a
    number so as to not overwrite any existing file with the same name.

    Arguments:
        recovery_path: The file or folder that is to be restored.
        backup_location: The folder containing all backups.
        search: Whether the user chooses the version from a menu or by binary serach.
    """
    recovery_relative_path = path_relative_to_backups(recovery_path, backup_location)
    unique_backups: dict[int, Path] = {}
    for backup in util.all_backups(backup_location):
        path = backup/recovery_relative_path
        if path.exists(follow_symlinks=False):
            inode = path.stat(follow_symlinks=False).st_ino
            unique_backups.setdefault(inode, path)

    logger.info("")
    if not unique_backups:
        logger.info("No backups found for %s", recovery_path)
        return

    backup_choices = sorted(unique_backups.values())
    if search:
        binary_search_recovery(recovery_path, backup_choices)
    else:
        recover_from_menu(recovery_path, backup_location, backup_choices)


def recover_from_menu(
        recovery_path: Path,
        backup_location: Path,
        backup_choices: list[Path]) -> None:
    """
    Choose which version of a path to recover from a list of backup dates.

    Arguments:
        recovery_path: File or folder in the user's data to recover
        backup_location: Folder containing all dated backups
        backup_choices: A list of backed up versions of the recovery target that are not hard links
            of each other
    """
    menu_choices: list[str] = []
    for backup_copy in backup_choices:
        backup_date = backup_copy.relative_to(backup_location).parts[1]
        path_type = fs.classify_path(backup_copy)
        menu_choices.append(f"{backup_date} ({path_type})")
    choice = console.choose_from_menu(menu_choices, "Version to recover")
    chosen_path = backup_choices[choice]
    recover_path_to_original_location(chosen_path, recovery_path)


def recover_path_to_original_location(backed_up_source: Path, destination: Path) -> None:
    """
    Copy a path from backup without clobbering existing data.

    Arguments:
        backed_up_source: The file or folder to be copied to its original location.
        destination: The full path to the original location. This should include the name of
            the recovered file or folder, not just the destination folder.

    Raises:
        RuntimeError: If the name of the backed up file and the destination don't match
    """
    if destination.exists(follow_symlinks=False) and destination.name != backed_up_source.name:
        raise RuntimeError(
            "The path to the backup and the path to the original location must have the same name:"
            f"\n{backed_up_source}\n{destination}")

    recovered_path = fs.unique_path_name(destination)
    logger.info("Copying %s to %s", backed_up_source, recovered_path)
    if fs.is_real_directory(backed_up_source):
        shutil.copytree(backed_up_source, recovered_path, symlinks=True)
    else:
        shutil.copy2(backed_up_source, recovered_path, follow_symlinks=False)


def binary_search_recovery(recovery_path: Path, backup_choices: list[Path]) -> None:
    """
    Use a binary search algorithm to have the user choose which version of a path to recover.

    At each step, a backed up version is copied to the current directory so the user can inspect it.
    They will then be asked if this is the correct version, or if they want a newer or older
    version.

    Arguments:
        recovery_path: The path to a user's file or folder that will be recovered
        backup_choices: All backups containing unique copies (not hard links) of the path being
            recovered
    """
    while True:
        index = len(backup_choices)//2
        path_to_backup = backup_choices[index]
        recover_path_to_original_location(path_to_backup, recovery_path)

        response = prompt_for_binary_choice(backup_choices)

        match response:
            case Binary_Response.CORRECT:
                return
            case Binary_Response.OLDER:
                backup_choices = backup_choices[:index]
            case Binary_Response.NEWER:
                backup_choices = backup_choices[index + 1:]


class Binary_Response(enum.StrEnum):
    """Valid values for user responses during binary search recovery."""

    CORRECT = "c"
    OLDER = "o"
    NEWER = "n"


def prompt_for_binary_choice(backup_choices: list[Path]) -> Binary_Response:
    """
    Prompt user for which set of backups to search next during binary search.

    Arguments:
        backup_choices: The backups that have not been eliminated by previous user choices.

    Returns:
        response: An enum indicating whether the current midpoint backup is too old, too new, or
            correct.
    """
    if len(backup_choices) == 1:
        logger.info("Only one choice for recovery.")
        return Binary_Response.CORRECT  # Since there's only one choice, it has to be correct.

    special_list_length = 2
    special_case = len(backup_choices) == special_list_length
    valid_choices = (
        {Binary_Response.CORRECT, Binary_Response.OLDER}
        if special_case else Binary_Response)
    question = (
            "Is the data [C]orrect, or do you want the [O]lder version?"
            if special_case else
            "Is the data [C]orrect, or do you want an [O]lder or [N]ewer version?")
    print(f"Press {console.cancel_key()} to quit early.")
    prompt = f"{question} [{'/'.join(valid_choices)}]: "
    while True:
        response = input(prompt)
        if not response:
            continue
        response = response[0].lower()
        if response in valid_choices:
            return cast(Binary_Response, response)
        else:
            print("Invalid response")


def path_relative_to_backups(user_path: Path, backup_location: Path) -> Path:
    """
    Return a path to a user's file or folder relative to the backups folder.

    Arguments:
        user_path: The full path to a file in the user's data
        backup_location: The folder containing all dated backups

    Returns:
        path: A relative path to be concatenated to the new dated backup folder that will be the
            destination of the copied or hardlinked file

    Raises:
        CommandLineError: If there are no backups or the user_path is not in the user's data
    """
    user_data_location = backup_info.backup_source(backup_location)
    if not user_data_location:
        raise exc.CommandLineError(f"No backups found at {backup_location}") from None

    try:
        return user_path.relative_to(user_data_location)
    except ValueError:
        raise exc.CommandLineError(
            f"{user_path} is not contained in the backup set "
            f"{backup_location}, which contains {user_data_location}.") from None


def start_recovery_from_backup(args: argparse.Namespace) -> None:
    """
    Recover a file or folder from a backup according to the command line.

    Arguments:
        args: Parsed command line options
    """
    backup_folder = fs.get_existing_path(args.backup_folder, "backup folder")
    console.print_run_title(args, "Recovering from backups")
    recover_path(fs.absolute_path(args.recover), backup_folder, search=args.search)


def choose_target_path_from_backups(
        args: argparse.Namespace,
        operation: str,
        *,
        only_files: bool) -> Path | None:
    """
    Choose a path from a list of backed up files and folders from a given directory.

    Arguments:
        args: Parsed command line arguments.
        operation: The operation that called this function: "recovery", "purging", etc.
        only_files: Whether only files should be included in the menu.

    Returns:
        path: A path chosen by the user for recovering or purging.
    """
    backup_folder = fs.get_existing_path(args.backup_folder, "backup folder")
    search_directory = fs.absolute_path(args.recover_list or args.purge_list or args.history_list)
    console.print_run_title(args, f"Listing files and directories for {operation}")
    logger.info("")
    logger.info("Searching for everything backed up from %s ...", search_directory)
    return search_backups(
        search_directory,
        backup_folder,
        missing_only=args.missing_only,
        operation=operation,
        only_files=only_files)


def choose_recovery_target_from_backups(args: argparse.Namespace) -> None:
    """
    Choose what to recover from a list of everything backed up from a folder.

    Arguments:
        args: Parsed command line options
    """
    backup_folder = fs.get_existing_path(args.backup_folder, "backup folder")
    chosen_recovery_path = choose_target_path_from_backups(args, "recovery", only_files=False)
    if chosen_recovery_path:
        recover_path(chosen_recovery_path, backup_folder, search=args.search)
