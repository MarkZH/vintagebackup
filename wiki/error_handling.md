# Error handling

Most of the time, reading the error messages and the backup logs should provide enough information to fix whatever goes wrong.
Some errors, however, might be more mysterious.

## Stale locks

If the computer shut down, restarted, of lost power during a backup, the next scheduled backup might immediately quit and log the something similar to the following message:

    Vintage Backup is already running backup on D:\Backups (PID 9876)

Usually, a backup folder is locked while Vintage Backup is doing work on it (creating backups, deleting backups, etc.) to prevent another instance of Vintage Backup from interfering.
The PID number is a process ID that one can use to identify the Vintage Backup process that is locking the folder.
However, if Vintage Backup was not shutdown cleanly (like in the above mentioned computer shutdowns), then the lock is never removed.
Thus, there will be no other Vintage Backup process and probably no process with ID 9876 either.

The solution is to run the following command:

    py -3.13 --remove-lock --backup-folder "D:\Backups"

This will remove the lock from the backup folder and allow more backups to proceed.
