Design an in-memory file system.


So basically we will have System
where we can create and manage file 

Is there heirarchy access
Are talking about content as well here

I am asuming any one accessing laptop can access file

DO we need to support hidden file feature as well 

Do we need to retreive file content as well

I assume following are contracts we need to support

create a directory
create a file 
a directory can have multiple sub directory and  multiple file 
A file has no nesting 

we are assuming casesenesitivty here 

update location of file 

Ideally i feel we are desgining something in terminal

where can create or delete or rename directoyr

We can go inside it 

We rename directory or file if exist and new name doesnt conflict

Moving a file from one directoty to another if location exist

Delete file or directory
A directory can only be delete if ithas no directory inside





Are we suppporting ~, *, .

Last but not least we should be able to switch form current location to any location if that location exist 


#############################
Finalised requirement
#############################


Good. Your understanding is correct. We are designing a simplified, terminal-like, in-memory file system.

## **1. Requirement clarification**

| Your question                       | Interviewer response                                               |
| ----------------------------------- | ------------------------------------------------------------------ |
| Hierarchical file system?           | Yes, starting from root `/`.                                       |
| File content management?            | Yes, support reading, writing and appending text content.          |
| User access and permissions?        | Single user. No authentication or access permissions.              |
| Hidden files?                       | Out of scope.                                                      |
| Nested directories?                 | Yes, arbitrary nesting.                                            |
| Files containing other files?       | No.                                                                |
| Case sensitivity?                   | Yes. `Test.txt` and `test.txt` are different files.                |
| Rename files and directories?       | Yes, provided the destination name does not conflict.              |
| Move files?                         | Yes.                                                               |
| Move directories?                   | Yes, including their contents.                                     |
| Delete files?                       | Yes.                                                               |
| Delete directories?                 | Only if completely empty, including both files and subdirectories. |
| Change current directory?           | Yes.                                                               |
| List directory contents?            | Yes.                                                               |
| Retrieve current working directory? | Yes.                                                               |

## **2. Path support**

| Path syntax                     | Supported? |
| ------------------------------- | ---------- |
| `/` — Root directory            | Yes        |
| `/home/docs` — Absolute path    | Yes        |
| `docs/file.txt` — Relative path | Yes        |
| `.` — Current directory         | Yes        |
| `..` — Parent directory         | Yes        |
| `~` — Home directory            | No         |
| `*` — Wildcard matching         | No         |
| Symbolic links                  | No         |

For example, if the current working directory is `/home/documents`, both `/home/documents/report.txt` and `report.txt` should resolve to the same file.

## **3. Non-functional requirements and constraints**

- Entirely in-memory, single JVM, Java 21.
- Support concurrent file system operations.
- Failed operations must not leave the file system in an inconsistent state.
- No persistence or crash recovery.
- No disk capacity limits, file versioning or distributed storage.
- One shared file system; each terminal session has its own current working directory.

## **4. Requirements agreement**

The following terminal-like operations are in scope:

| Command  | Purpose                  |
| -------- | ------------------------ |
| `mkdir`  | Create directory         |  P0
| `touch`  | Create file              |  P0
| `ls`     | List directory contents  |  P0
| `cd`     | Change current directory |  P0
| `pwd`    | Get current directory    |  P0
| `read`   | Read file content        |  P0
| `write`  | Replace file content     |  P0
| `append` | Append file content      |  P1
| `mv`     | Move file or directory   |  P1
| `rename` | Rename file or directory |  P1
| `rm`     | Delete file              |  P0
| `rmdir`  | Delete empty directory   |  P0

I've chosen to include directory movement, concurrent operations and session-specific working directories as additional scope decisions.

**Are we aligned on these requirements?**

If yes, proceed with your entire LLD independently. I will reserve my evaluation, design challenges and concurrency questions for the final discussion.




FileSystemService
| `mkdir`  | Create directory         |  P0
| `touch`  | Create file              |  P0
| `ls`     | List directory contents  |  P0
| `cd`     | Change current directory |  P0



| `pwd`    | Get current directory    |  P0
| `read`   | Read file content        |  P0
| `write`  | Replace file content     |  P0
| `rm`     | Delete file              |  P0
| `rmdir`  | Delete empty directory   |  P0


Document 
type
Map<String,Document> lsitOfInternalDirectories
prevDocument 
currentPAth
currentDoc


File 
content
append


Directory


FileHeirarchy
Document root 


getRequiredPathDocumentIfExist()


addDirectory(Document director)

touch(Document file) 

ls(String path)


cd() move to new dirctory if exists




