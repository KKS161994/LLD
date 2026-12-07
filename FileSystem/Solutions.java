package FileSystem;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Solutions {
    static enum Type {
        FILE,
        DIRECTORY
    }

    private static class Document {
        Type type = Type.DIRECTORY;
        String currentPath;
        Document parentDir;
        Map<String, Document> nestedDirs;
        String name;

        Document(String name, String currentPath, Type type, Document prevDocument) {
            this.currentPath = currentPath;
            this.type = type;
            this.parentDir = prevDocument;
            this.nestedDirs = new HashMap<>();
            this.name = name;
        }

        boolean isDir() {
            return this.type.equals(Type.DIRECTORY);
        }
    }

    static class File extends Document {
        private StringBuilder content;

        File(String name, String content, String currentPAth, Document parentDir) {
            super(name, currentPAth, Type.FILE, parentDir);
            this.content = new StringBuilder();
            replace(content);
        }

        void replace(String content) {
            this.content.setLength(0);
            this.content.append(content);

        }

    }

    static class Directory extends Document {

        Directory(String name, String currentPAth, Document parentDir) {
            super(name, currentPAth, Type.DIRECTORY, parentDir);

        }
    }

    static class FileTraveller {

        Document rootNode, currentNode;

        FileTraveller() {
            this.rootNode = new Directory("/", "/", rootNode);
            this.currentNode = rootNode;
        }

        boolean mkdir(String path, String newDirName) {
            Document iterator = traveser(path);
            if (iterator == null)
                return false;
            if (iterator.nestedDirs.containsKey(newDirName)) {
                return false;
            }
            Document newDir = new Directory(newDirName, path + "/" + newDirName, iterator);
            iterator.nestedDirs.put(newDirName, newDir);

            return true;
        }

        boolean touch(String path, String newFileName, String content) {
            Document iterator = traveser(path);
            if (iterator == null)
                return false;
            if (iterator.nestedDirs.containsKey(newFileName)) {
                return false;
            }
            Document newFile = new File(newFileName, content, path + "/" + newFileName, iterator);
            iterator.nestedDirs.put(newFileName, newFile);
            return true;
        }

        List<String> ls(String path) {
            Document iterator = traveser(path);
            if (iterator == null)
                return null;

            return iterator.nestedDirs.keySet().stream().toList();

        }

        boolean cd(String path) {
            Document iterator = traveser(path);
            if (iterator == null)
                return false;
            currentNode = iterator;
            return true;
        }

        boolean rmDir(String path) {
            Document iterator = traveser(path);
            if (iterator == null)
                return false;
            Document parentDoc = iterator.parentDir;
            if (parentDoc == null || !iterator.nestedDirs.isEmpty())
                return false;

            parentDoc.nestedDirs.remove(iterator.name);
            return true;
        }

        boolean rm(String path) {
            Document file = traveser(path);
            if (file == null || file.isDir())
                return false;
            Document parentDoc = file.parentDir;
            if (parentDoc == null)
                return false;
            parentDoc.nestedDirs.remove(file.name);
            return true;
        }

        String pwd() {
            Deque<String> directories = new ArrayDeque<>();
            Document node = currentNode;

            while (node != null) {
                if (!node.name.isEmpty() && !node.name.equals("/")) {
                    directories.addFirst(node.name);
                }

                node = node.parentDir;
            }

            return "/" + String.join("/", directories);
        }

        boolean write(String path, String content) {
            Document file = traveser(path);
            if (file == null)
                return false;
            if (file == null || file.isDir())
                return false;
            ((File) file).replace(content);
            return true;
        }

        String read(String path) {

            Document file = traveser(path);
            if (file == null || file.isDir())
                return "";
            return ((File) file).content.toString();

        }

        Document traveser(String path) {

            // Start with root dire

            Document tempNode = path.startsWith("/")
                    ? rootNode
                    : currentNode;

            tempNode = tempNode != null ? tempNode : currentNode;
            String[] paths = path.split("/");
            for (String index : paths) {
                if (!tempNode.isDir())
                    return null;
                if (index.isEmpty() || index.equals(".")) {
                    continue;
                }

                else if (index.equals("..")) {
                    if (tempNode.parentDir == null)
                        return null;
                    tempNode = tempNode.parentDir;
                    continue;
                }

                Map<String, Document> tempDirs = tempNode.nestedDirs;
                if (tempDirs.containsKey(index)) {
                    tempNode = tempDirs.get(index);
                    continue;
                }
                return null;
            }

            return tempNode;

        }

    }
}
