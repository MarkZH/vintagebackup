# Creating a history of a file

Since a file will be backed up every time it changes, a complete history of a file going back to the earliest backup can be created.
The options `--history` and `--history-list` can be used to put all historical versions of a file in one place.

### `--history`, `-r`

The parameter to this option is the name of a file for which a history will be created.
The copied files constituting the history will be placed in the current directory.

The copied files will be renamed to include the date that version of the file was backed up.
If an existing file already has that name, the history file will be renamed to avoid overwriting data.
See the [section on --recover](recover.md#--recover--r) for details.

### `--history-list`

The parameter to this option is a folder.
If no folder is specified, the current directory is used.
A list of every file that has been backed up from this folder will be displayed in a menu.
Once a selection is made, that the history of the file created as if by `--history`.

## Required option

### `--backup-folder`, `-b`

The recovery functions need to know where the backups are stored.
