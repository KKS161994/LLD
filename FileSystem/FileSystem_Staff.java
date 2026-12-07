package FileSystem;

import java.util.*;

public class FileSystem_Staff{

    // ==================== DATA MODEL ====================

    private abstract static class Node {

        final String name;
        final Directory parent;

        Node(String name, Directory parent) {
            this.name = name;
            this.parent = parent;
        }
    }

    private static final class Directory extends Node {

        final Map<String, Node> children = new HashMap<>();

        Directory(String name, Directory parent) {
            super(name, parent);
        }
    }

    private static final class File extends Node {

        String content;

        File(String name, Directory parent, String content) {
            super(name, parent);
            this.content = content;
        }
    }

    private record Target(Directory parent, String name) {}

    // ==================== FILESYSTEM STATE ====================

    private final Directory root = new Directory("", null);

    private final Map<Directory, Integer> activeDirectories =
            new HashMap<>();

    // ==================== VALIDATION ====================

    private void validatePath(String path) {

        if (path == null || path.isEmpty()
                || path.indexOf('\0') >= 0) {

            throw new IllegalArgumentException("Invalid path");
        }
    }

    private Directory requireDirectory(Node node) {

        if (!(node instanceof Directory directory)) {
            throw new IllegalStateException("Not a directory");
        }

        return directory;
    }

    // ==================== PATH RESOLUTION ====================

    private Node resolve(Directory cwd, String path) {

        validatePath(path);

        Node current = path.startsWith("/") ? root : cwd;

        for (String part : path.split("/")) {

            if (part.isEmpty()) {
                continue;
            }

            Directory directory = requireDirectory(current);

            if (part.equals(".")) {
                continue;
            }

            if (part.equals("..")) {

                current = directory.parent == null
                        ? root
                        : directory.parent;

                continue;
            }

            current = directory.children.get(part);

            if (current == null) {
                throw new NoSuchElementException(
                        "Path not found: " + path);
            }
        }

        if (path.endsWith("/")) {
            requireDirectory(current);
        }

        return current;
    }

    private Target resolveTarget(Directory cwd, String path) {

        validatePath(path);

        // Remove trailing separators in O(n).
        int end = path.length();

        while (end > 1 && path.charAt(end - 1) == '/') {
            end--;
        }

        path = path.substring(0, end);

        int index = path.lastIndexOf('/');

        String name = path.substring(index + 1);

        if (name.isEmpty()
                || name.equals(".")
                || name.equals("..")) {

            throw new IllegalArgumentException("Invalid name");
        }

        Directory parent;

        if (index == -1) {

            parent = cwd;

        } else {

            String parentPath = index == 0
                    ? "/"
                    : path.substring(0, index);

            parent = requireDirectory(resolve(cwd, parentPath));
        }

        return new Target(parent, name);
    }

    // ==================== MKDIR ====================

    private void mkdir(Directory cwd, String path) {

        Target target = resolveTarget(cwd, path);

        Directory parent = target.parent();
        String name = target.name();

        if (parent.children.containsKey(name)) {
            throw new IllegalStateException("Already exists");
        }

        parent.children.put(
                name,
                new Directory(name, parent)
        );
    }

    // ==================== WRITE FILE ====================

    private void writeFile(
            Directory cwd,
            String path,
            String content) {

        Objects.requireNonNull(content, "Content cannot be null");

        validatePath(path);

        if (path.endsWith("/")) {
            throw new IllegalArgumentException("Invalid file path");
        }

        Target target = resolveTarget(cwd, path);

        Directory parent = target.parent();
        String name = target.name();

        Node existing = parent.children.get(name);

        if (existing instanceof Directory) {
            throw new IllegalStateException("Target is a directory");
        }

        if (existing instanceof File file) {

            file.content = content;
            return;
        }

        parent.children.put(
                name,
                new File(name, parent, content)
        );
    }

    // ==================== READ FILE ====================

    private String readFile(Directory cwd, String path) {

        Node node = resolve(cwd, path);

        if (!(node instanceof File file)) {
            throw new IllegalStateException("Not a file");
        }

        return file.content;
    }

    // ==================== LIST DIRECTORY ====================

    private List<String> ls(Directory cwd, String path) {

        Node node = resolve(cwd, path);

        if (node instanceof File) {
            return List.of(node.name);
        }

        Directory directory = requireDirectory(node);

        List<String> names =
                new ArrayList<>(directory.children.keySet());

        Collections.sort(names);

        return names;
    }

    // ==================== REMOVE FILE ====================

    private void rm(Directory cwd, String path) {

        Node node = resolve(cwd, path);

        if (!(node instanceof File)) {
            throw new IllegalStateException("Not a file");
        }

        node.parent.children.remove(node.name);
    }

    // ==================== REMOVE DIRECTORY ====================

    private void rmdir(Directory cwd, String path) {

        Directory directory =
                requireDirectory(resolve(cwd, path));

        if (directory == root) {
            throw new IllegalStateException("Cannot delete root");
        }

        if (!directory.children.isEmpty()) {
            throw new IllegalStateException("Directory is not empty");
        }

        if (activeDirectories.containsKey(directory)) {
            throw new IllegalStateException("Directory is in use");
        }

        directory.parent.children.remove(directory.name);
    }

    // ==================== PRINT WORKING DIRECTORY ====================

    private String pwd(Directory cwd) {

        Deque<String> components = new ArrayDeque<>();

        Directory current = cwd;

        while (current.parent != null) {

            components.addFirst(current.name);

            current = current.parent;
        }

        return "/" + String.join("/", components);
    }

    // ==================== SESSION MANAGEMENT ====================

    public synchronized Session createSession() {

        incrementUsage(root);

        return new Session(root);
    }

    private void incrementUsage(Directory directory) {

        activeDirectories.merge(
                directory,
                1,
                Integer::sum
        );
    }

    private void decrementUsage(Directory directory) {

        activeDirectories.computeIfPresent(
                directory,
                (key, count) -> count == 1 ? null : count - 1
        );
    }

    // ==================== SESSION ====================

    public final class Session implements AutoCloseable {

        private Directory cwd;
        private boolean closed;

        private Session(Directory cwd) {
            this.cwd = cwd;
        }

        private void ensureOpen() {

            if (closed) {
                throw new IllegalStateException("Session closed");
            }
        }

        // Change directory
        public void cd(String path) {

            synchronized (FileSystem_Staff.this) {

                ensureOpen();

                Directory next =
                        requireDirectory(resolve(cwd, path));

                if (next == cwd) {
                    return;
                }

                decrementUsage(cwd);
                incrementUsage(next);

                cwd = next;
            }
        }

        // Print working directory
        public String pwd() {

            synchronized (FileSystem_Staff.this) {

                ensureOpen();

                return FileSystem_Staff.this.pwd(cwd);
            }
        }

        // Create directory
        public void mkdir(String path) {

            synchronized (FileSystem_Staff.this) {

                ensureOpen();

                FileSystem_Staff.this.mkdir(cwd, path);
            }
        }

        // Create or overwrite file
        public void writeFile(String path, String content) {

            synchronized (FileSystem_Staff.this) {

                ensureOpen();

                FileSystem_Staff.this.writeFile(cwd, path, content);
            }
        }

        // Read file
        public String readFile(String path) {

            synchronized (FileSystem_Staff.this) {

                ensureOpen();

                return FileSystem_Staff.this.readFile(cwd, path);
            }
        }

        // List current directory
        public List<String> ls() {
            return ls(".");
        }

        // List specified directory
        public List<String> ls(String path) {

            synchronized (FileSystem_Staff.this) {

                ensureOpen();

                return FileSystem_Staff.this.ls(cwd, path);
            }
        }

        // Remove file
        public void rm(String path) {

            synchronized (FileSystem_Staff.this) {

                ensureOpen();

                FileSystem_Staff.this.rm(cwd, path);
            }
        }

        // Remove directory
        public void rmdir(String path) {

            synchronized (FileSystem_Staff.this) {

                ensureOpen();

                FileSystem_Staff.this.rmdir(cwd, path);
            }
        }

        // Close session
        @Override
        public void close() {

            synchronized (FileSystem_Staff.this) {

                if (!closed) {

                    decrementUsage(cwd);

                    closed = true;
                }
            }
        }
    }

    // ==================== DRIVER CODE ====================

    public static void main(String[] args) {

        FileSystem_Staff fs = new FileSystem_Staff();

        try (
                Session session1 = fs.createSession();
                Session session2 = fs.createSession()
        ) {

            System.out.println(session1.pwd());

            session1.mkdir("/home");
            session1.mkdir("/tmp");
            session1.mkdir("/home/user");

            session1.cd("/home/user");

            session1.writeFile(
                    "notes.txt",
                    "Hello World"
            );

            session1.writeFile(
                    "java.txt",
                    "Java Programming"
            );

            System.out.println(session1.pwd());
            System.out.println(session1.ls());
            System.out.println(session1.readFile("notes.txt"));

            // Independent session
            session2.cd("/tmp");

            System.out.println(session2.pwd());

            // Shared filesystem
            System.out.println(
                    session2.readFile("/home/user/notes.txt")
            );

            // Overwrite existing file
            session1.writeFile("notes.txt", "Updated content");

            System.out.println(
                    session2.readFile("/home/user/notes.txt")
            );

            // Relative path traversal
            session1.cd("..");

            System.out.println(session1.pwd());

            session1.cd("./user");

            System.out.println(session1.pwd());

            // Remove files
            session1.rm("notes.txt");
            session1.rm("java.txt");

            // Cannot delete active working directory
            try {

                session2.rmdir("/home/user");

            } catch (IllegalStateException e) {

                System.out.println(e.getMessage());
            }

            // Leave directory before deleting
            session1.cd("/");

            session2.rmdir("/home/user");

            System.out.println(session1.ls("/home"));

            System.out.println(session1.ls("/"));
        }
    }
}
