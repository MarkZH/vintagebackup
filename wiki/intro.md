# Running Vintage Backup

Vintage backup can be started from the command lines in a number of ways.

These commands print a summary of all options for running Vintage backup:

    python vintagebackup.py
    python vintagebackup.py -h
    python vintagebackup.py --help

This command creates a new backup according to the `<backup options>` that follow:

    python vintageabackup.py <backup options>

This command performs the `<action>` according to the `<action options>`:

    python vintagebackup.py <action> <action options>

The possible values for `<action>` are:
- `-r` or `--recover` for recovering files from backup
- `--recover-list` for listing files in a directory that can be recovered
- `--find-missing` for finding files that are backed up but no longer appear among a user's files
- `--history` for creating a history of a file from all unique backed up versions
- `--history-list` for choosing a file from a menu for which to create a history
- `--move-backup` for moving backups to another location
- `--verify-only` to verify the most recent backup by comparing backed up files with the user's files without first creating a new backup
- `--verify-checksum` to run a checksum operation to verify that backed up files have not changed since being created.
- `--preview-filter` to display what files will be backed up
- `--preview-filter-exclusions` to display what files will be excluded from backups
- `--restore` to revert the backed up folder to a previous state by copying files from a backup
- `--purge` to remove all copies of a file from all backups
- `--purge-list` to choose a purge target from a list of files and folders in a directory
- `--delete-only` to delete a backup without first creating a new one

Please note that Python 3.13 or later is required.
If multiple versions of Python are installed, make sure that a recent enough version is used when running Vintage Backup.


# Vintage Backup operations

- [Backup](backup.md)
- [Recover files and folders from backup](recover.md)
- [Restore all data from backup](restore.md)
- [Verify backup](verification.md)
- [Delete old backups](delete.md)
- [Purge files and folders from backups](purge.md)
- [Find files that have gone missing](find_missing_files.md)
- [Create history of backed up file](history.md)
- [Move backups to new location](move_backups.md)
- [Handling errors](error_handling.md)

The `--help` or `-h` parameter also prints an overview of the program's command line parameters.
See [this page](other_options.md) for more options.

# Configuration file

[Using a configuration file](configuration_file.md)

# Automating backups

The best way to make sure your data is regularly backed up is to automate the backup process.
The sections below have instructions for scheduling backups on various operating systems.

1. [Windows with Task Scheduler](automating_windows_backups.md)
2. [Linux with cron](automating_linux_backups.md)

# Contributing to this project

1. Create issues to report bugs or request features.
2. Submit pull requests (see the [code style guide](code_style.md) and the [testing information](testing.md)).
3. Improve this documentation by editting the files in the `wiki` folder and submitting a pull request.
