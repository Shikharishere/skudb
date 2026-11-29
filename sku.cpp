/*
    skuDB - skuba db 🐈
    Author : Shikhar Upadhyay
*/

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>
#include <unistd.h>
#include <arpa/inet.h>
#include <cerrno>
#include <sys/socket.h>
#include <csignal>
#include <mutex>
#include <netinet/in.h>
#include <thread>

using namespace std;

const uint32_t COLUMN_USERNAME_SIZE = 32;
const uint32_t COLUMN_EMAIL_SIZE = 255;

enum class ExecuteResult {
  EXECUTE_TABLE_FULL,
  EXECUTE_SUCCESS,
  EXECUTE_DUPLICATE_KEY,
  EXECUTE_UNSUPPORTED_COMMAND,
  EXECUTE_KEY_NOT_FOUND,
  EXECUTE_TABLE_NOT_FOUND,
  EXECUTE_TABLE_ALREADY_EXISTS
};

enum class MetaCommandResult {
  META_COMMAND_SUCCESS,
  META_COMMAND_UNRECOGNIZED_COMMAND
};

enum class PrepareResult {
  PREPARE_SUCCESS,
  PREPARE_UNRECOGNIZED_STATEMENT,
  PREPARE_SYNTAX_ERROR,
  PREPARE_STRING_TOO_LONG,
  PREPARE_NEGATIVE_ID
};

enum class StatementType { 
  STATEMENT_INSERT, 
  STATEMENT_SELECT, 
  STATEMENT_UPDATE, 
  STATEMENT_DELETE,
  STATEMENT_CREATE_TABLE
};

enum class NodeType : uint8_t { NODE_INTERNAL, NODE_LEAF };

// ============================================================================
// LAYOUT CONSTANTS
// ============================================================================
const uint32_t ID_SIZE = sizeof(uint32_t);
const uint32_t USERNAME_SIZE = COLUMN_USERNAME_SIZE;
const uint32_t EMAIL_SIZE = COLUMN_EMAIL_SIZE;
const uint32_t ID_OFFSET = 0;
const uint32_t USERNAME_OFFSET = ID_OFFSET + ID_SIZE;
const uint32_t EMAIL_OFFSET = USERNAME_OFFSET + USERNAME_SIZE;
const uint32_t ROW_SIZE = ID_SIZE + USERNAME_SIZE + EMAIL_SIZE;

const uint32_t PAGE_SIZE = 4096;
const uint32_t TABLE_MAX_PAGES = 1000;
const uint32_t INVALID_PAGE_NUM = UINT32_MAX;

// Common Node Header Layout
const uint32_t NODE_TYPE_SIZE = sizeof(uint8_t);
const uint32_t NODE_TYPE_OFFSET = 0;
const uint32_t IS_ROOT_SIZE = sizeof(uint8_t);
const uint32_t IS_ROOT_OFFSET = NODE_TYPE_SIZE;
const uint32_t PARENT_POINTER_SIZE = sizeof(uint32_t);
const uint32_t PARENT_POINTER_OFFSET = IS_ROOT_OFFSET + IS_ROOT_SIZE;
const uint32_t COMMON_NODE_HEADER_SIZE =
    NODE_TYPE_SIZE + IS_ROOT_SIZE + PARENT_POINTER_SIZE;

// Leaf Node Header Layout
const uint32_t LEAF_NODE_NUM_CELLS_SIZE = sizeof(uint32_t);
const uint32_t LEAF_NODE_NUM_CELLS_OFFSET = COMMON_NODE_HEADER_SIZE;
const uint32_t LEAF_NODE_NEXT_LEAF_SIZE = sizeof(uint32_t);
const uint32_t LEAF_NODE_NEXT_LEAF_OFFSET =
    LEAF_NODE_NUM_CELLS_SIZE + LEAF_NODE_NUM_CELLS_OFFSET;
const uint32_t LEAF_NODE_HEADER_SIZE = COMMON_NODE_HEADER_SIZE +
                                       LEAF_NODE_NUM_CELLS_SIZE +
                                       LEAF_NODE_NEXT_LEAF_SIZE;

// Leaf Node Body Layout
const uint32_t LEAF_NODE_KEY_SIZE = sizeof(uint32_t);
const uint32_t LEAF_NODE_KEY_OFFSET = 0;
const uint32_t LEAF_NODE_VALUE_SIZE = ROW_SIZE;
const uint32_t LEAF_NODE_VALUE_OFFSET =
    LEAF_NODE_KEY_OFFSET + LEAF_NODE_KEY_SIZE;
const uint32_t LEAF_NODE_CELL_SIZE = LEAF_NODE_KEY_SIZE + LEAF_NODE_VALUE_SIZE;
const uint32_t LEAF_NODE_SPACE_FOR_CELLS = PAGE_SIZE - LEAF_NODE_HEADER_SIZE;
const uint32_t LEAF_NODE_MAX_CELLS =
    LEAF_NODE_SPACE_FOR_CELLS / LEAF_NODE_CELL_SIZE;
const uint32_t LEAF_NODE_RIGHT_SPLIT_COUNT = (LEAF_NODE_MAX_CELLS + 1) / 2;
const uint32_t LEAF_NODE_LEFT_SPLIT_COUNT =
    (LEAF_NODE_MAX_CELLS + 1) - LEAF_NODE_RIGHT_SPLIT_COUNT;

// Internal Node Header Layout
const uint32_t INTERNAL_NODE_NUM_KEYS_SIZE = sizeof(uint32_t);
const uint32_t INTERNAL_NODE_NUM_KEYS_OFFSET = COMMON_NODE_HEADER_SIZE;
const uint32_t INTERNAL_NODE_RIGHT_CHILD_SIZE = sizeof(uint32_t);
const uint32_t INTERNAL_NODE_RIGHT_CHILD_OFFSET =
    INTERNAL_NODE_NUM_KEYS_OFFSET + INTERNAL_NODE_NUM_KEYS_SIZE;
const uint32_t INTERNAL_NODE_HEADER_SIZE = COMMON_NODE_HEADER_SIZE +
                                           INTERNAL_NODE_NUM_KEYS_SIZE +
                                           INTERNAL_NODE_RIGHT_CHILD_SIZE;

// Internal Node Body Layout
const uint32_t INTERNAL_NODE_KEY_SIZE = sizeof(uint32_t);
const uint32_t INTERNAL_NODE_CHILD_SIZE = sizeof(uint32_t);
const uint32_t INTERNAL_NODE_CELL_SIZE =
    INTERNAL_NODE_KEY_SIZE + INTERNAL_NODE_CHILD_SIZE;
const uint32_t INTERNAL_NODE_MAX_KEYS = 3;

// Catalog Page layout (page 0)
const uint32_t CATALOG_NUM_TABLES_SIZE = sizeof(uint32_t);
const uint32_t CATALOG_NUM_TABLES_OFFSET = 0;
const uint32_t CATALOG_HEADER_SIZE = CATALOG_NUM_TABLES_SIZE;

const uint32_t TABLE_NAME_SIZE = 32;
const uint32_t TABLE_ROOT_PAGE_SIZE = sizeof(uint32_t);
const uint32_t CATALOG_ENTRY_SIZE = TABLE_NAME_SIZE + TABLE_ROOT_PAGE_SIZE;
const uint32_t CATALOG_MAX_TABLES = 
  (PAGE_SIZE - CATALOG_HEADER_SIZE) / CATALOG_ENTRY_SIZE; // 113 tables

// wire protocol constants
const uint8_t REQ_QUERY = 0x01;
const uint8_t REQ_PING = 0x02;
const uint8_t REQ_DISCONNECT = 0x03;

const uint8_t RES_OK = 0x00;
const uint8_t RES_ERROR = 0x01;

const uint32_t MAX_WIRE_PAYLOAD_SIZE = 1024 * 1024; // 1 MB


// ============================================================================
// 1. CATALOG PAGE VIEW: Wraps page 0 to store (tableName -> rootPageNum)
// ============================================================================

class CatalogPage {
  private:
    uint8_t *data;
  
  public:
    explicit CatalogPage(uint8_t *pageData): data(pageData) {}

    void initialize() {
      numTables() = 0;
    }

    uint32_t &numTables() {
      return *reinterpret_cast<uint32_t *>(data + CATALOG_NUM_TABLES_OFFSET);
    }

    uint8_t *entry(uint32_t index) {
      return data + CATALOG_HEADER_SIZE + (index * CATALOG_ENTRY_SIZE);
    }

    char *tableName(uint32_t index) {
      return reinterpret_cast<char *>(entry(index));
    }

    uint32_t &tableRootPage(uint32_t index) {
      return *reinterpret_cast<uint32_t *>(entry(index) + TABLE_NAME_SIZE);
    }

    void addEntry(const string &name, uint32_t rootPage) {
      uint32_t index = numTables();
      char *nameDest = tableName(index);
      memset(nameDest, 0, TABLE_NAME_SIZE);
      strncpy(nameDest, name.c_str(), TABLE_NAME_SIZE - 1);
      tableRootPage(index) = rootPage;
      numTables() += 1;
    }

};


// ============================================================================
// 1. ROW: Encapsulates row data and its binary serialization
// ============================================================================
struct Row {
  uint32_t id = 0;
  char username[COLUMN_USERNAME_SIZE]{};
  char email[COLUMN_EMAIL_SIZE]{};

  void serialize(uint8_t *dest) const {
    memcpy(dest + ID_OFFSET, &id, ID_SIZE);
    memcpy(dest + USERNAME_OFFSET, username, USERNAME_SIZE);
    memcpy(dest + EMAIL_OFFSET, email, EMAIL_SIZE);
  }

  void deserialize(const uint8_t *src) {
    memcpy(&id, src + ID_OFFSET, ID_SIZE);
    memcpy(username, src + USERNAME_OFFSET, USERNAME_SIZE);
    memcpy(email, src + EMAIL_OFFSET, EMAIL_SIZE);
  }

  void print() const {
    cout << "(" << id << ", " << username << ", " << email << ")" << endl;
  }
};

struct Statement {
  StatementType type;
  string tableName;
  Row row_to_insert;
};

struct QueryResult {
  bool ok = true;
  string message = "";
  uint32_t rowsAffected = 0;
  vector<Row> rows;

  static QueryResult success (const string &msg, uint32_t affected = 0) {
    QueryResult res;
    res.ok = true;
    res.message = msg;
    res.rowsAffected = affected;
    return res;
  }

  static QueryResult error(const string &msg) {
    QueryResult res;
    res.ok = false;
    res.message = msg;
    return res;
  }
};

// ============================================================================
// 2. PAGER: Owns the disk file and 4KB memory pages (RAII)
// ============================================================================
class Pager {
private:
  FILE *fileDescriptor = nullptr;
  long fileLength = 0;
  uint32_t numPages = 0;
  uint8_t *pages[TABLE_MAX_PAGES]{};

public:
  explicit Pager(const char *filename) {
    fileDescriptor = fopen(filename, "r+b");
    if (fileDescriptor == nullptr) {
      fileDescriptor = fopen(filename, "w+b");
    }
    if (fileDescriptor == nullptr) {
      cerr << "Unable to open file\n";
      exit(EXIT_FAILURE);
    }

    fseek(fileDescriptor, 0, SEEK_END);
    fileLength = ftell(fileDescriptor);
    fseek(fileDescriptor, 0, SEEK_SET);

    if (fileLength % PAGE_SIZE != 0) {
      cout << "DB file is not a whole number of pages. Corrupt file." << endl;
      exit(EXIT_FAILURE);
    }

    numPages = fileLength / PAGE_SIZE;
  }

  ~Pager() {
    for (uint32_t i = 0; i < numPages; i++) {
      if (pages[i] != nullptr) {
        flush(i);
        delete[] pages[i];
        pages[i] = nullptr;
      }
    }

    if (fclose(fileDescriptor) == -1) {
      cout << "Error closing db file\n";
      exit(EXIT_FAILURE);
    }

    for (uint32_t i = 0; i < TABLE_MAX_PAGES; i++) {
      if (pages[i] != nullptr) {
        delete[] pages[i];
        pages[i] = nullptr;
      }
    }
  }

  void flushAll() {
    for(uint32_t i = 0; i < numPages; i++) {
      if(pages[i] != nullptr) {
        flush(i);
      }
    }

    // push user-space buffer(heap) -> OS kernel page cache
    fflush(fileDescriptor);

    // push OS kernel page cache -> physical storage device
    fsync(fileno(fileDescriptor));
  }

  uint8_t *getPage(uint32_t pageNum) {
    if (pageNum >= TABLE_MAX_PAGES) {
      cout << "Tried to fetch page number out of bounds. " << pageNum
           << " >= " << TABLE_MAX_PAGES << endl;
      exit(EXIT_FAILURE);
    }

    if (pages[pageNum] == nullptr) {
      uint8_t *page = new uint8_t[PAGE_SIZE]();
      uint32_t savedPages = fileLength / PAGE_SIZE;

      if (pageNum < savedPages) {
        fseek(fileDescriptor, pageNum * PAGE_SIZE, SEEK_SET);
        size_t bytesRead = fread(page, 1, PAGE_SIZE, fileDescriptor);
        (void)bytesRead;
      }

      pages[pageNum] = page;

      if (pageNum >= numPages) {
        numPages = pageNum + 1;
      }
    }

    return pages[pageNum];
  }

  void flush(uint32_t pageNum) {
    if (pages[pageNum] == nullptr) {
      cout << "Tried to flush null\n";
      exit(EXIT_FAILURE);
    }
    fseek(fileDescriptor, pageNum * PAGE_SIZE, SEEK_SET);
    fwrite(pages[pageNum], 1, PAGE_SIZE, fileDescriptor);
  }

  uint32_t getNumPages() const { return numPages; }
  uint32_t getUnusedPageNum() const { return numPages; }
};

// ============================================================================
// 3. B-TREE NODE VIEW CLASSES: Encapsulate all byte-offset pointer arithmetic
// ============================================================================
class Node {
protected:
  uint8_t *data;

public:
  explicit Node(uint8_t *pageData) : data(pageData) {}

  uint8_t *raw() const { return data; }

  NodeType getType() const {
    return static_cast<NodeType>(data[NODE_TYPE_OFFSET]);
  }

  void setType(NodeType type) {
    data[NODE_TYPE_OFFSET] = static_cast<uint8_t>(type);
  }

  bool isRoot() const { return static_cast<bool>(data[IS_ROOT_OFFSET]); }

  void setRoot(bool root) { data[IS_ROOT_OFFSET] = static_cast<uint8_t>(root); }

  uint32_t &parent() {
    return *reinterpret_cast<uint32_t *>(data + PARENT_POINTER_OFFSET);
  }
};

class LeafNode : public Node {
public:
  explicit LeafNode(uint8_t *pageData) : Node(pageData) {}

  void initialize() {
    setType(NodeType::NODE_LEAF);
    setRoot(false);
    numCells() = 0;
    nextLeaf() = 0;
  }

  uint32_t &numCells() {
    return *reinterpret_cast<uint32_t *>(data + LEAF_NODE_NUM_CELLS_OFFSET);
  }

  uint8_t *cell(uint32_t cellNum) {
    return data + LEAF_NODE_HEADER_SIZE + (cellNum * LEAF_NODE_CELL_SIZE);
  }

  uint32_t &key(uint32_t cellNum) {
    return *reinterpret_cast<uint32_t *>(cell(cellNum));
  }

  uint8_t *value(uint32_t cellNum) {
    return cell(cellNum) + LEAF_NODE_KEY_SIZE;
  }

  uint32_t getMaxKey() { return key(numCells() - 1); }

  uint32_t &nextLeaf() {
    return *reinterpret_cast<uint32_t *>(data + LEAF_NODE_NEXT_LEAF_OFFSET);
  }
};

class InternalNode : public Node {
public:
  explicit InternalNode(uint8_t *pageData) : Node(pageData) {}

  void initialize() {
    setType(NodeType::NODE_INTERNAL);
    setRoot(false);
    numKeys() = 0;
    rightChild() = INVALID_PAGE_NUM;
  }

  uint32_t &numKeys() {
    return *reinterpret_cast<uint32_t *>(data + INTERNAL_NODE_NUM_KEYS_OFFSET);
  }

  uint32_t &rightChild() {
    return *reinterpret_cast<uint32_t *>(data +
                                         INTERNAL_NODE_RIGHT_CHILD_OFFSET);
  }

  uint8_t *cell(uint32_t cellNum) {
    return data + INTERNAL_NODE_HEADER_SIZE +
           (cellNum * INTERNAL_NODE_CELL_SIZE);
  }

  // Returns a direct reference into the 4KB page buffer, NEVER a local
  // variable!
  uint32_t &child(uint32_t childNum) {
    uint32_t keys = numKeys();
    if (childNum > keys) {
      cout << "Tried to access childNum " << childNum << " > numKeys " << keys
           << endl;
      exit(EXIT_FAILURE);
    } else if (childNum == keys) {
      return rightChild();
    } else {
      return *reinterpret_cast<uint32_t *>(cell(childNum));
    }
  }

  uint32_t findChild(uint32_t keyNum) {
    uint32_t keys = numKeys();
    uint32_t minIndex = 0;
    uint32_t maxIndex = keys;

    while (minIndex != maxIndex) {
      uint32_t index = (minIndex + maxIndex) / 2;
      uint32_t keyToRight = key(index);
      if (keyToRight >= keyNum) {
        maxIndex = index;
      } else {
        minIndex = index + 1;
      }
    }

    return minIndex;
  }

  uint32_t &key(uint32_t keyNum) {
    return *reinterpret_cast<uint32_t *>(cell(keyNum) +
                                         INTERNAL_NODE_CHILD_SIZE);
  }
};

// For an internal node, its max key is recursively the max key of its
// right child!
uint32_t getNodeMaxKey(Pager *pager, uint8_t *pageData) {
  Node node(pageData);
  if (node.getType() == NodeType::NODE_LEAF) {
    return LeafNode(pageData).getMaxKey();
  }
  InternalNode internal(pageData);
  uint8_t *rightChildPage = pager->getPage(internal.rightChild());
  return getNodeMaxKey(pager, rightChildPage);
}

// ============================================================================
// 4. CURSOR & TABLE CLASSES: Manage B+ Tree traversal, splitting, and roots
// ============================================================================
class Table;

class Cursor {
public:
  Table *table;
  uint32_t pageNum;
  uint32_t cellNum;
  bool endOfTable;

  Cursor(Table *tbl, uint32_t pg, uint32_t cell, bool end = false)
      : table(tbl), pageNum(pg), cellNum(cell), endOfTable(end) {}

  uint8_t *value();
  void advance();
  void insert(uint32_t key, const Row &row);
  void erase();

private:
  void splitAndInsert(uint32_t key, const Row &row);
};

class Table {
public:
  Pager *pager;
  uint32_t rootPageNum;

  explicit Table(Pager *p, uint32_t rootPage) : pager(p), rootPageNum(rootPage) {}

  ~Table() = default; 

  Cursor start() {
    Cursor cursor = find(0);
    LeafNode leafNode(pager->getPage(cursor.pageNum));
    uint32_t numCells = leafNode.numCells();
    cursor.endOfTable = (numCells == 0);
    return cursor;
  }

  Cursor find(uint32_t key) {
    uint8_t *rootPage = pager->getPage(rootPageNum);
    Node rootNode(rootPage);

    if (rootNode.getType() == NodeType::NODE_LEAF) {
      return findInLeaf(rootPageNum, key);
    } else {
      return findInInternal(rootPageNum, key);
    }
  }

  // Updates grandchildren parent pointers if old root was an internal
  // node
  void createNewRoot(uint32_t rightChildPageNum) {
    uint8_t *rootPage = pager->getPage(rootPageNum);
    uint8_t *rightChildPage = pager->getPage(rightChildPageNum);
    uint32_t leftChildPageNum = pager->getUnusedPageNum();
    uint8_t *leftChildPage = pager->getPage(leftChildPageNum);

    Node oldRoot(rootPage);
    if (oldRoot.getType() == NodeType::NODE_INTERNAL) {
      InternalNode rightChildInternal(rightChildPage);
      rightChildInternal.initialize();
      InternalNode leftChildInternal(leftChildPage);
      leftChildInternal.initialize();
    }

    // Copy old root data into leftChildPage
    memcpy(leftChildPage, rootPage, PAGE_SIZE);
    Node leftChild(leftChildPage);
    leftChild.setRoot(false);

    if (leftChild.getType() == NodeType::NODE_INTERNAL) {
      InternalNode leftInternal(leftChildPage);
      for (uint32_t i = 0; i < leftInternal.numKeys(); i++) {
        Node child(pager->getPage(leftInternal.child(i)));
        child.parent() = leftChildPageNum;
      }
      Node rChild(pager->getPage(leftInternal.rightChild()));
      rChild.parent() = leftChildPageNum;
    }

    // Re-initialize root page as an Internal Node with 1 key and 2 children
    InternalNode rootNode(rootPage);
    rootNode.initialize();
    rootNode.setRoot(true);
    rootNode.numKeys() = 1;
    rootNode.child(0) = leftChildPageNum;
    rootNode.key(0) = getNodeMaxKey(pager, leftChildPage);
    rootNode.rightChild() = rightChildPageNum;

    leftChild.parent() = rootPageNum;
    Node rightChild(rightChildPage);
    rightChild.parent() = rootPageNum;
  }

  void printTree(uint32_t pageNum = 0, uint32_t indentationLevel = 0) {
    uint8_t *page = pager->getPage(pageNum);
    Node node(page);

    if (node.getType() == NodeType::NODE_LEAF) {
      LeafNode leaf(page);
      uint32_t numKeys = leaf.numCells();
      indent(indentationLevel);
      cout << "- leaf (size " << numKeys << ")" << endl;
      for (uint32_t i = 0; i < numKeys; i++) {
        indent(indentationLevel + 1);
        cout << "- " << leaf.key(i) << endl;
      }
    } else {
      InternalNode internal(page);
      uint32_t numKeys = internal.numKeys();
      indent(indentationLevel);
      cout << "- internal (size " << numKeys << ")" << endl;
      if (numKeys > 0) {
        for (uint32_t i = 0; i < numKeys; i++) {
          printTree(internal.child(i), indentationLevel + 1);
          indent(indentationLevel + 1);
          cout << "- key " << internal.key(i) << endl;
        }
        printTree(internal.rightChild(), indentationLevel + 1);
      }
    }
  }

  void splitAndInsertInternal(uint32_t parentPageNum, uint32_t childPageNum) {
    uint32_t oldPageNum = parentPageNum;
    InternalNode oldNode(pager->getPage(parentPageNum));
    uint32_t oldMax = getNodeMaxKey(pager, oldNode.raw());

    uint8_t *childPage = pager->getPage(childPageNum);
    uint32_t childMax = getNodeMaxKey(pager, childPage);

    uint32_t newPageNum = pager->getUnusedPageNum();

    bool splittingRoot = oldNode.isRoot();

    uint8_t *parentPage;
    uint8_t *newPage;
    if (splittingRoot) {
      createNewRoot(newPageNum);
      parentPage = pager->getPage(rootPageNum);
      // If we are splitting the root, createNewRoot copied old root to its left
      // child (child 0)
      InternalNode rootInternal(parentPage);
      oldPageNum = rootInternal.child(0);
      oldNode = InternalNode(pager->getPage(oldPageNum));
    } else {
      parentPage = pager->getPage(oldNode.parent());
      newPage = pager->getPage(newPageNum);
      InternalNode newNodeInit(newPage);
      newNodeInit.initialize();
    }

    InternalNode newNode(pager->getPage(newPageNum));
    uint32_t curPageNum = oldNode.rightChild();
    uint8_t *curPage = pager->getPage(curPageNum);

    // First put right child into new node and set right child of old node to
    // invalid page number
    insertIntoInternal(newPageNum, curPageNum);
    Node(curPage).parent() = newPageNum;
    oldNode.rightChild() = INVALID_PAGE_NUM;

    // For each key until you get to the middle key, move the key and the child
    // to the new node
    for (int i = INTERNAL_NODE_MAX_KEYS - 1; i > INTERNAL_NODE_MAX_KEYS / 2;
         i--) {
      curPageNum = oldNode.child(i);
      curPage = pager->getPage(curPageNum);

      insertIntoInternal(newPageNum, curPageNum);
      Node(curPage).parent() = newPageNum;

      oldNode.numKeys()--;
    }

    // Set child before middle key, which is now the highest key, to be node's
    // right child, and decrement number of keys
    oldNode.rightChild() = oldNode.child(oldNode.numKeys() - 1);
    oldNode.numKeys()--;

    // Determine which of the two nodes after the split should contain the child
    // to be inserted, and insert the child
    uint32_t maxAfterSplit = getNodeMaxKey(pager, oldNode.raw());
    uint32_t destinationPageNum =
        (childMax < maxAfterSplit) ? oldPageNum : newPageNum;

    insertIntoInternal(destinationPageNum, childPageNum);
    Node(childPage).parent() = destinationPageNum;

    InternalNode parentInternal(parentPage);
    updateInternalNodeKey(parentInternal, oldMax,
                          getNodeMaxKey(pager, oldNode.raw()));

    if (!splittingRoot) {
      insertIntoInternal(oldNode.parent(), newPageNum);
      newNode.parent() = oldNode.parent();
    }
  }

  void insertIntoInternal(uint32_t parentPageNum, uint32_t childPageNum) {
    InternalNode parent(pager->getPage(parentPageNum));
    uint8_t *childPage = pager->getPage(childPageNum);
    uint32_t childMaxKey = getNodeMaxKey(pager, childPage);
    uint32_t index = parent.findChild(childMaxKey);

    uint32_t originalNumKeys = parent.numKeys();

    if (originalNumKeys >= INTERNAL_NODE_MAX_KEYS) {
      splitAndInsertInternal(parentPageNum, childPageNum);
      return;
    }

    uint32_t rightChildPageNum = parent.rightChild();

    // An internal node with a right child of INVALID_PAGE_NUM is empty
    if (rightChildPageNum == INVALID_PAGE_NUM) {
      parent.rightChild() = childPageNum;
      return;
    }

    uint8_t *rightChildPage = pager->getPage(rightChildPageNum);

    // If we are already at the max number of keys, we cannot increment before
    // splitting. Since we handled >= INTERNAL_NODE_MAX_KEYS above, it is safe
    // to increment here.
    parent.numKeys() = originalNumKeys + 1;

    uint32_t rightChildMaxKey = getNodeMaxKey(pager, rightChildPage);

    if (childMaxKey > rightChildMaxKey) {
      // Replace right child
      parent.child(originalNumKeys) = rightChildPageNum;
      parent.key(originalNumKeys) = rightChildMaxKey;
      parent.rightChild() = childPageNum;
    } else {
      // Make room for the new cell
      for (uint32_t i = originalNumKeys; i > index; i--) {
        uint8_t *destination = parent.cell(i);
        uint8_t *source = parent.cell(i - 1);
        memcpy(destination, source, INTERNAL_NODE_CELL_SIZE);
      }
      parent.child(index) = childPageNum;
      parent.key(index) = childMaxKey;
    }
  }

  void updateInternalNodeKey(InternalNode &node, uint32_t oldKey,
                             uint32_t newKey) {
    uint32_t oldChildIndex = node.findChild(oldKey);
    node.key(oldChildIndex) = newKey;
  }

  void rebalanceLeafNode(uint32_t pageNum) {
    LeafNode node(pager->getPage(pageNum));
    uint32_t parentPageNum = node.parent();
    InternalNode parent(pager->getPage(parentPageNum));

    // find node's exact index
    uint32_t childIndex = 0;
    while (childIndex <= parent.numKeys()) {
      if (parent.child(childIndex) == pageNum) {
        break;
      }
      childIndex++;
    }

    uint32_t leftSiblingPageNum = INVALID_PAGE_NUM;
    uint32_t rightSiblingPageNum = INVALID_PAGE_NUM;

    if (childIndex > 0) {
      leftSiblingPageNum = parent.child(childIndex - 1);
    } 
    if (childIndex < parent.numKeys()) {
      rightSiblingPageNum = parent.child(childIndex + 1);
    }

    uint32_t minCells = LEAF_NODE_MAX_CELLS / 2;

    // try to borrow from left sibling
    if(leftSiblingPageNum != INVALID_PAGE_NUM) {
      LeafNode leftSibling(pager->getPage(leftSiblingPageNum));
      if(leftSibling.numCells() > minCells) {
        uint32_t oldLeftMax = leftSibling.getMaxKey();

        // shift all our cells to the right by 1 to make a hold at index 0
        for (uint32_t i = node.numCells(); i > 0; i--) {
          memcpy(node.cell(i), node.cell(i - 1), LEAF_NODE_CELL_SIZE);
        }

        memcpy(node.cell(0), leftSibling.cell(leftSibling.numCells() - 1), LEAF_NODE_CELL_SIZE);

        node.numCells() += 1;
        leftSibling.numCells() -= 1;

        // update the parent
        uint32_t newLeftMax = leftSibling.getMaxKey();
        updateInternalNodeKey(parent, oldLeftMax, newLeftMax);
        return;
      }
    }

    // try to borrow from right sibling
    if(rightSiblingPageNum != INVALID_PAGE_NUM) {
      LeafNode rightSibling(pager->getPage(rightSiblingPageNum));
      if(rightSibling.numCells() > minCells) {
        uint32_t oldNodeMax = node.getMaxKey();

        memcpy(node.cell(node.numCells()), rightSibling.cell(0), LEAF_NODE_CELL_SIZE);

        // shift all right siblings cells to left by 1 
        for(uint32_t i = 0; i < rightSibling.numCells() - 1; i++) {
          memcpy(rightSibling.cell(i), rightSibling.cell(i + 1), LEAF_NODE_CELL_SIZE);
        }

        node.numCells() += 1;
        rightSibling.numCells() -= 1;

        // update the parent
        uint32_t newNodeMax = node.getMaxKey();
        updateInternalNodeKey(parent, oldNodeMax, newNodeMax);
        return;
      }
    }

    // If both siblings are at bare min
    // we must merge (left first if not possiblethen with right)
    if (leftSiblingPageNum != INVALID_PAGE_NUM) {
      mergeLeafNodes(leftSiblingPageNum, pageNum);
    } else {
      mergeLeafNodes(pageNum, rightSiblingPageNum);
    }
  }

  void mergeLeafNodes(uint32_t leftPageNum, uint32_t rightPageNum) {
    LeafNode leftNode(pager->getPage(leftPageNum));
    LeafNode rightNode(pager->getPage(rightPageNum));

    uint32_t leftNumCells = leftNode.numCells();
    uint32_t rightNumCells = rightNode.numCells();

    for(uint32_t i = 0; i < rightNumCells; i++) {
      memcpy(leftNode.cell(leftNumCells + 1), rightNode.cell(i), LEAF_NODE_CELL_SIZE);
    }

    leftNode.numCells() = leftNumCells + rightNumCells;
    leftNode.nextLeaf() = rightNode.nextLeaf();

    // deleting the empty right node
    uint32_t parentPageNum = leftNode.parent();
    deleteFromInternal(parentPageNum, rightPageNum);
  }

  // extract everything onto a temporary array, delete the child and write array back
  void deleteFromInternal(uint32_t parentPageNum, uint32_t childPageNum) {
    InternalNode parent(pager->getPage(parentPageNum));
    uint32_t originalNumKeys = parent.numKeys();

    // temporary arrays
    uint32_t tempChildren[10];
    uint32_t tempKeys[10];
    uint32_t childIndex = 0;

    for(uint32_t i = 0; i <= originalNumKeys; i++) {
      tempChildren[i] = parent.child(i);
      if(tempChildren[i] == childPageNum) {
        childIndex = i;
      }
      if(i < originalNumKeys) {
        tempKeys[i] = parent.key(i);
      }
    }

    // shift the children array 
    for(uint32_t i = childIndex; i < originalNumKeys; i++) {
      tempChildren[i] = tempChildren[i + 1];
    }

    // shift the keys array
    uint32_t keyIndex = (childIndex < 0) ? childIndex - 1 : 0;
    for(uint32_t i = keyIndex; i < originalNumKeys; i++) {
      tempKeys[i] = tempKeys[i + 1];
    }

    // write arrays back to the parent
    parent.numKeys() = originalNumKeys - 1;
    for(uint32_t i = 0; i < parent.numKeys(); i++) {
      *reinterpret_cast<uint32_t *>(parent.cell(i)) = tempChildren[i];
      parent.key(i) = tempKeys[i];
    }
    parent.rightChild() = tempChildren[parent.numKeys()];

    if (parent.isRoot() && parent.numKeys() == 0) {
      uint32_t survivingChildPageNum = parent.rightChild();
      uint8_t *survivingChildPage = pager->getPage(survivingChildPageNum);
      uint8_t *rootPage = pager->getPage(rootPageNum);

      // copy the surviving child directly into the rootPageNum
      memcpy(rootPage, survivingChildPage, PAGE_SIZE);
      Node newRoot(rootPage);
      newRoot.setRoot(true);

      // if the tree shrank from height 3 -> 2, reparent the new root's children
      if(newRoot.getType() == NodeType::NODE_INTERNAL) {
        InternalNode newRootInternal(rootPage);
        for(uint32_t i = 0; i < newRootInternal.numKeys(); i++) {
          Node child(pager->getPage(newRootInternal.child(i)));
          child.parent() = rootPageNum;
        }

        Node rChild(pager->getPage(newRootInternal.rightChild()));
        rChild.parent() = rootPageNum;
      }
    } else if (!parent.isRoot() && parent.numKeys() < INTERNAL_NODE_MAX_KEYS / 2) {
      cout << "Uh :)" << endl;
    }
  }

private:
  static void indent(uint32_t level) {
    for (uint32_t i = 0; i < level; i++) {
      cout << "  ";
    }
  }

  Cursor findInLeaf(uint32_t pageNum, uint32_t key) {
    LeafNode node(pager->getPage(pageNum));
    uint32_t numCells = node.numCells();

    uint32_t minIndex = 0;
    uint32_t onePastMaxIndex = numCells;

    while (onePastMaxIndex != minIndex) {
      uint32_t index = (minIndex + onePastMaxIndex) / 2;
      uint32_t keyAtIndex = node.key(index);
      if (key == keyAtIndex) {
        return Cursor(this, pageNum, index);
      } else if (key < keyAtIndex) {
        onePastMaxIndex = index;
      } else {
        minIndex = index + 1;
      }
    }

    return Cursor(this, pageNum, minIndex);
  }

  Cursor findInInternal(uint32_t pageNum, uint32_t key) {
    InternalNode node(pager->getPage(pageNum));
    uint32_t childIndex = node.findChild(key);
    uint32_t childNum = node.child(childIndex);

    Node child(pager->getPage(childNum));

    if (child.getType() == NodeType::NODE_LEAF) {
      return findInLeaf(childNum, key);
    } else {
      return findInInternal(childNum, key);
    }
  }

};

// ============================================================================
// CURSOR METHOD IMPLEMENTATIONS
// ============================================================================
inline uint8_t *Cursor::value() {
  LeafNode node(table->pager->getPage(pageNum));
  return node.value(cellNum);
}

inline void Cursor::advance() {
  LeafNode node(table->pager->getPage(pageNum));
  cellNum++;
  if (cellNum >= node.numCells()) {
    uint32_t nextPageNum = node.nextLeaf();
    if (nextPageNum == 0) {
      endOfTable = true;
    } else {
      pageNum = nextPageNum;
      cellNum = 0;
    }
  }
}

inline void Cursor::insert(uint32_t key, const Row &row) {
  LeafNode node(table->pager->getPage(pageNum));
  uint32_t numCells = node.numCells();

  if (numCells >= LEAF_NODE_MAX_CELLS) {
    splitAndInsert(key, row);
    return;
  }

  if (cellNum < numCells) {
    for (uint32_t i = numCells; i > cellNum; i--) {
      memcpy(node.cell(i), node.cell(i - 1), LEAF_NODE_CELL_SIZE);
    }
  }

  node.numCells() += 1;
  node.key(cellNum) = key;
  row.serialize(node.value(cellNum));
}

inline void Cursor::erase() {
  LeafNode node(table->pager->getPage(pageNum));
  uint32_t numCells = node.numCells();

  // shifting every cell one slot to left
  for(uint32_t i = cellNum; i < numCells - 1; i++) {
    memcpy(node.cell(i), node.cell(i + 1), LEAF_NODE_CELL_SIZE);
  }

  // shrink node's cell count
  node.numCells() -= 1;

  uint32_t minCells = LEAF_NODE_MAX_CELLS / 2;

  if(!node.isRoot() && node.numCells() < minCells) {
    table->rebalanceLeafNode(pageNum);
  }
}

inline void Cursor::splitAndInsert(uint32_t key, const Row &row) {
  LeafNode oldNode(table->pager->getPage(pageNum));
  uint32_t oldMaxKey = getNodeMaxKey(table->pager, oldNode.raw());
  uint32_t newPageNum = table->pager->getUnusedPageNum();
  LeafNode newNode(table->pager->getPage(newPageNum));
  newNode.initialize();
  newNode.parent() = oldNode.parent();
  newNode.nextLeaf() = oldNode.nextLeaf();
  oldNode.nextLeaf() = newPageNum;

  for (int32_t i = LEAF_NODE_MAX_CELLS; i >= 0; i--) {
    LeafNode &destNode = (i >= static_cast<int32_t>(LEAF_NODE_LEFT_SPLIT_COUNT))
                             ? newNode
                             : oldNode;
    uint32_t indexWithinNode = i % LEAF_NODE_LEFT_SPLIT_COUNT;

    if (i == static_cast<int32_t>(cellNum)) {
      row.serialize(destNode.value(indexWithinNode));
      destNode.key(indexWithinNode) = key;
    } else if (i > static_cast<int32_t>(cellNum)) {
      memcpy(destNode.cell(indexWithinNode), oldNode.cell(i - 1),
             LEAF_NODE_CELL_SIZE);
    } else {
      memcpy(destNode.cell(indexWithinNode), oldNode.cell(i),
             LEAF_NODE_CELL_SIZE);
    }
  }

  oldNode.numCells() = LEAF_NODE_LEFT_SPLIT_COUNT;
  newNode.numCells() = LEAF_NODE_RIGHT_SPLIT_COUNT;

  if (oldNode.isRoot()) {
    table->createNewRoot(newPageNum);
  } else {
    uint32_t parentPageNum = oldNode.parent();
    uint32_t newMaxKey = getNodeMaxKey(table->pager, oldNode.raw());
    InternalNode parent(table->pager->getPage(parentPageNum));

    table->updateInternalNodeKey(parent, oldMaxKey, newMaxKey);
    table->insertIntoInternal(parentPageNum, newPageNum);
  }
}

// ============================================================================
// 5. DATABASE CLASS: Owns Pager, manages Page 0 Catalog & all Tables
// ============================================================================
class Database {
  private:
    Pager *pager;
    unordered_map<string, Table *> tables;

  public:
    explicit Database(const char *filename) {
      pager = new Pager(filename);

      if(pager->getNumPages() == 0) {
        // Brand new DB file: reserve pager 0 as an empty system catalog
        // calling getPage(0) automatically bumps pager->numPages to 1
        CatalogPage catalog(pager->getPage(0));
        catalog.initialize();
      } else {
        CatalogPage catalog(pager->getPage(0));
        uint32_t count = catalog.numTables();
        for(uint32_t i = 0; i < count; i++) {
          string name(catalog.tableName(i));
          uint32_t rootPage = catalog.tableRootPage(i);
          tables[name] = new Table(pager, rootPage);
        }
      }
    }

    ~Database() {
      for(auto &pair : tables) {
        delete pair.second;
      }
      // flush page 0 + all table pages to disk cleanly
      delete pager;
    }

    Table *getTable(const string &name) {
      auto it = tables.find(name);
      if(it == tables.end()) {
        return nullptr;
      }
      return it->second;
    }

    void flush() {
      pager->flushAll();
    }

    bool createTable(const string &name) {
      if(tables.find(name) != tables.end()) {
        return false; // duplicate table name
      }

      CatalogPage catalog(pager->getPage(0));
      if(catalog.numTables() == CATALOG_MAX_TABLES) {
        cout << "\nError: Catalog full (max " << CATALOG_MAX_TABLES
             << " tables)." << endl;
             return false;
      }

      // Allocate a new page for this table's root and initialize it
      // as a LeafNode
      uint32_t rootPageNum = pager->getUnusedPageNum();
      LeafNode rootNode(pager->getPage(rootPageNum));
      rootNode.initialize();
      rootNode.setRoot(true);

      // Add new table's info to Catalog and in-memory map
      catalog.addEntry(name, rootPageNum);
      tables[name] = new Table(pager, rootPageNum);
      return true;
    }

    void printTables() {
      if(tables.empty()) {
        cout << "\nNo tables in database." << endl;
        return;
      }
      cout << "\nTables:\n";
      for(const auto &pair: tables) {
        cout << "- " << pair.first << " (root page " << pair.second->rootPageNum
             << ")" << endl;
      }
    }
};


// Stream I/O Helpers
bool readExact(int fd, void *buffer, size_t numBytes) {
  uint8_t *ptr = static_cast<uint8_t *>(buffer);
  size_t totalRead = 0;

  while(totalRead < numBytes) {
    ssize_t bytesRead = recv(fd, ptr + totalRead, numBytes - totalRead, 0);
    if(bytesRead == 0) {
      return false; // client closed the connection cleanly (EOF)
    }

    if(bytesRead < 0) {
      if(errno == EINTR) {
        continue; // interrupt signal, safe to retry
      }
      return false; // socket error
    }
    totalRead += static_cast<size_t>(bytesRead);
  }
  return true;
}

bool writeExact(int fd, const void *buffer, size_t numBytes) {
  const uint8_t *ptr = static_cast<const uint8_t *>(buffer);
  size_t totalWritten = 0;

  while(totalWritten < numBytes) {
    ssize_t bytesWritten = send(fd, ptr + totalWritten, numBytes - totalWritten, MSG_NOSIGNAL);
    if(bytesWritten == 0) {
      return false; // client closed the connection cleanly (EOF)
    }

    if(bytesWritten < 0) {
      if(errno == EINTR) {
        continue; // interrupt signal, safe to retry
      }
      return false; // socket error
    }
    totalWritten += static_cast<size_t>(bytesWritten);
  }
  return true;
}

class WireWriter {
  private:
    vector<uint8_t> buffer;

  public:
    void writeUint8(uint8_t val) {
      buffer.push_back(val);
    }

    void writeUint32(uint32_t val) {
      uint32_t netVal = htonl(val); // Host -> Big-Endian
      const uint8_t *bytes = reinterpret_cast<const uint8_t *>(&netVal);
      buffer.insert(buffer.end(), bytes, bytes + sizeof(uint32_t));
    }

    void writeBytes(const void *data, size_t len) {
      const uint8_t *bytes = static_cast<const uint8_t *>(data);
      buffer.insert(buffer.end(), bytes, bytes + len);
    }

    void writeString(const string &str) {
      writeUint32(static_cast<uint32_t>(str.size()));
      writeBytes(str.data(), str.size());
    }

    const uint8_t *data() const { return buffer.data(); }
    size_t size() const { return buffer.size(); }
};

bool recvRequest(int clientFd, uint8_t &msgType, string &payload) {
  // Read 1-byte msg type
  if(!readExact(clientFd, &msgType, sizeof(uint8_t))) {
    return false;
  }

  // Read 4-byte Big-Endian payload length
  uint32_t netLen = 0;
  if(!readExact(clientFd, &netLen, sizeof(uint32_t))) {
    return false;
  }

  uint32_t payloadLen = ntohl(netLen); // Big-Endian -> Host

  // Reject absurdly large frames
  if(payloadLen > MAX_WIRE_PAYLOAD_SIZE) {
    return false;
  }

  // Read the exact payload bytes
  payload.resize(payloadLen);
  if(payloadLen > 0) {
    if(!readExact(clientFd, &payload[0], payloadLen)) {
      return false;
    }
  }

  return true;
}

bool sendResponse(int clientFd, const QueryResult &result) {
  WireWriter body;

  if(!result.ok) {
    body.writeString(result.message);
  } else {
    body.writeUint32(result.rowsAffected);
    body.writeString(result.message);
    body.writeUint32(static_cast<uint32_t>(result.rows.size()));
  }

  for(const Row &row : result.rows) {
    body.writeUint32(row.id);

    size_t userLen = strnlen(row.username, COLUMN_USERNAME_SIZE);
    size_t emailLen = strnlen(row.email, COLUMN_EMAIL_SIZE);
    body.writeString(string(row.username, userLen));
    body.writeString(string(row.email, emailLen));
  }

  // Wrapping body in 5-byte envelope
  WireWriter frame;
  frame.writeUint8(result.ok ? RES_OK : RES_ERROR);
  frame.writeUint32(static_cast<uint32_t>(body.size()));
  frame.writeBytes(body.data(), body.size());

  return writeExact(clientFd, frame.data(), frame.size());
}


// ============================================================================
// REPL & EXECUTION FUNCTIONS
// ============================================================================
void printPrompt() { cout << "^_^ : "; }

void readInputBuffer(string &inputBuffer) {
  if (!getline(cin, inputBuffer)) {
    exit(EXIT_SUCCESS);
  }
}

MetaCommandResult doMetaCommand(string &inputBuffer, Database *db) {
  stringstream ss(inputBuffer);
  string command;
  ss >> command;

  if (command == ".exit") {
    delete db;
    cout << "Exiting...\nMeowwww angyyyyy!\n😾😾😾😾😾\n";
    exit(EXIT_SUCCESS);
  } else if (command == ".tables") {
    db->printTables();
    return MetaCommandResult::META_COMMAND_SUCCESS;
  } else if (command == ".btree") {
    string tableName;
    if(!(ss >> tableName)) {
      cout << "\nUsage: .btree <table_name>" << endl;
      return MetaCommandResult::META_COMMAND_SUCCESS;
    }
    Table *table = db->getTable(tableName);
    if(table == nullptr) {
      cout << "\nError: Table '" << tableName << "' not found" << endl;
      return MetaCommandResult::META_COMMAND_SUCCESS;
    }
    cout << "Tree (" << tableName << "):\n";
    table->printTree(table->rootPageNum, 0);
    return MetaCommandResult::META_COMMAND_SUCCESS;
  } else if (command == ".constants") {
    cout << "Constants: \n";
    cout << "ROW_SIZE: " << ROW_SIZE << endl;
    cout << "COMMON_NODE_HEADER_SIZE: " << COMMON_NODE_HEADER_SIZE << endl;
    cout << "LEAF_NODE_HEADER_SIZE: " << LEAF_NODE_HEADER_SIZE << endl;
    cout << "LEAF_NODE_CELL_SIZE: " << LEAF_NODE_CELL_SIZE << endl;
    cout << "LEAF_NODE_SPACE_FOR_CELLS: " << LEAF_NODE_SPACE_FOR_CELLS << endl;
    cout << "LEAF_NODE_MAX_CELLS: " << LEAF_NODE_MAX_CELLS << endl;
    cout << "CATALOG_MAX_TABLES: " << CATALOG_MAX_TABLES << endl;
    return MetaCommandResult::META_COMMAND_SUCCESS;
  } else {
    return MetaCommandResult::META_COMMAND_UNRECOGNIZED_COMMAND;
  }
}

PrepareResult prepareStatement(string inputBuffer, Statement *statement) {
  string command;
  stringstream ss(inputBuffer);
  ss >> command;

  if (command == "create") {
    string subCommand, tableName;
    if ((ss >> subCommand >> tableName) && subCommand == "table") {
      if (tableName.length() >= TABLE_NAME_SIZE) {
        return PrepareResult::PREPARE_STRING_TOO_LONG;
      }
      statement->type = StatementType::STATEMENT_CREATE_TABLE;
      statement->tableName = tableName;
      return PrepareResult::PREPARE_SUCCESS;
    }
    return PrepareResult::PREPARE_SYNTAX_ERROR;
  } else if (command == "insert" || command == "update") {
    statement->type = (command == "insert") ? StatementType::STATEMENT_INSERT
                                            : StatementType::STATEMENT_UPDATE;
    string tableName, usernameStr, emailStr;
    int id;
    if (ss >> tableName >> id >> usernameStr >> emailStr) {
      if (tableName.length() >= TABLE_NAME_SIZE ||
          usernameStr.length() >= COLUMN_USERNAME_SIZE ||
          emailStr.length() >= COLUMN_EMAIL_SIZE) {
        return PrepareResult::PREPARE_STRING_TOO_LONG;
      }
      if (id < 0) {
        return PrepareResult::PREPARE_NEGATIVE_ID;
      }

      statement->tableName = tableName;
      statement->row_to_insert.id = static_cast<uint32_t>(id);
      strcpy(statement->row_to_insert.username, usernameStr.c_str());
      strcpy(statement->row_to_insert.email, emailStr.c_str());
      return PrepareResult::PREPARE_SUCCESS;
    }
    return PrepareResult::PREPARE_SYNTAX_ERROR;
  } else if (command == "select") {
    string tableName;
    if (ss >> tableName) {
      statement->type = StatementType::STATEMENT_SELECT;
      statement->tableName = tableName;
      return PrepareResult::PREPARE_SUCCESS;
    }
    return PrepareResult::PREPARE_SYNTAX_ERROR;
  } else if (command == "delete") {
    string tableName;
    int id;
    if (ss >> tableName >> id) {
      if (id < 0) {
        return PrepareResult::PREPARE_NEGATIVE_ID;
      }
      statement->type = StatementType::STATEMENT_DELETE;
      statement->tableName = tableName;
      statement->row_to_insert.id = static_cast<uint32_t>(id);
      return PrepareResult::PREPARE_SUCCESS;
    }
    return PrepareResult::PREPARE_SYNTAX_ERROR;
  }

  return PrepareResult::PREPARE_UNRECOGNIZED_STATEMENT;
}

QueryResult executeInsert(Statement *statement, Table *table) {
  Row &rowToInsert = statement->row_to_insert;
  uint32_t keyToInsert = rowToInsert.id;
  Cursor cursor = table->find(keyToInsert);

  LeafNode node(table->pager->getPage(cursor.pageNum));
  if (cursor.cellNum < node.numCells()) {
    if (node.key(cursor.cellNum) == keyToInsert) {
      return QueryResult::error("Error: Duplicate key.");
    }
  }

  cursor.insert(keyToInsert, rowToInsert);
  return QueryResult::success("Inserted 1 row successfully!", 1);
}

QueryResult executeSelect(Statement *statement, Table *table) {
  QueryResult res;
  res.ok = true;
  
  Cursor cursor = table->start();
  Row row;

  while (!cursor.endOfTable) {
    row.deserialize(cursor.value());
    res.rows.push_back(row);
    cursor.advance();
  }

  res.message = to_string(res.rows.size()) + " rows projected!";

  return res;
}

QueryResult executeUpdate(Statement *statement, Table *table) {
  Row &rowToUpdate = statement->row_to_insert;
  uint32_t keyToUpdate = rowToUpdate.id;

  Cursor cursor = table->find(keyToUpdate);
  LeafNode node(table->pager->getPage(cursor.pageNum));

  if(cursor.cellNum < node.numCells() && node.key(cursor.cellNum) == keyToUpdate) {
    rowToUpdate.serialize(cursor.value());
    return QueryResult::success("Updated 1 row successfully!", 1);
  }

  return QueryResult::error("Error: Key not found.");
}

QueryResult executeDelete(Statement *statement, Table *table) {

  uint32_t keyToDelete = statement->row_to_insert.id;

  Cursor cursor = table->find(keyToDelete);
  LeafNode node(table->pager->getPage(cursor.pageNum));

  if(cursor.cellNum < node.numCells() && node.key(cursor.cellNum) == keyToDelete) {
    cursor.erase();
    return QueryResult::success("Deleted 1 row successfully!", 1);
  }

  return QueryResult::error("Error: Key not found.");
}

QueryResult executeQuery(const string &inputBuffer, Database *db) {
  Statement statement;
  switch (prepareStatement(inputBuffer, &statement)) {
  case PrepareResult::PREPARE_SUCCESS:
    break;
  case PrepareResult::PREPARE_NEGATIVE_ID:
    return QueryResult::error("Error: ID must be positive.");
  case PrepareResult::PREPARE_STRING_TOO_LONG:
    return QueryResult::error("Error: String is too long.");
  case PrepareResult::PREPARE_SYNTAX_ERROR:
    return QueryResult::error("Error: Syntax error. Could not parse statement.");
  case PrepareResult::PREPARE_UNRECOGNIZED_STATEMENT:
    return QueryResult::error("Error: Unrecognized keyword at start of '" +
                              inputBuffer + "'.");
  }

  if(statement.type == StatementType::STATEMENT_CREATE_TABLE) {
    if(!db->createTable(statement.tableName)) {
      return QueryResult::error("Error: Table '" + statement.tableName + 
                                "' already exists.");
    }
    db->flush(); // Persist page 0 catalog + new root page immediately
    return QueryResult::success("Table '" + statement.tableName + 
                               "' created successfully!", 0);
  }

  Table *table = db->getTable(statement.tableName);
  if (table == nullptr) {
    return QueryResult::error("Error: Table '" + statement.tableName +
                              "' not found.");
  }

  QueryResult result;
  bool isWrite = false;

  switch (statement.type) {
  case StatementType::STATEMENT_INSERT:
    result = executeInsert(&statement, table);
    isWrite = true;
    break;
  case StatementType::STATEMENT_SELECT:
    result = executeSelect(&statement, table);
    break;
  case StatementType::STATEMENT_UPDATE:
    result = executeUpdate(&statement, table);
    isWrite = true;
    break;
  case StatementType::STATEMENT_DELETE:
    result = executeDelete(&statement, table);
    isWrite = true;
    break;
  default:
    return QueryResult::error("Error: Unsupported command.");
  }

  // Persist every successful mutation immediately for server crash-safety
  if (isWrite && result.ok) {
    db->flush();
  }

  return result;
}

// ============================================================================
// SERVER CONCURRENCY & GRACEFUL SHUTDOWN STATE
// ============================================================================
volatile sig_atomic_t g_stopServer = 0;
mutex g_dbMutex;
bool g_dbClosed = false;

// Async-signal-safe handler: ONLY flips an atomic flag, never calls cout/delete!
void handleSigint(int /*signum*/) {
  g_stopServer = 1;
}

void handleClient(int clientFd, Database *db) {
  uint8_t msgType = 0;
  string payload;

  while(!g_stopServer) {
    // read the next framed request
    if(!recvRequest(clientFd, msgType, payload)) {
      break; // client dc'ed or sent bad frame
    }

    if(msgType == REQ_DISCONNECT) {
      sendResponse(clientFd, QueryResult::success("Goodbye", 0));
      break;
    }

    if(msgType == REQ_PING) {
      if(!sendResponse(clientFd, QueryResult::success("PONG", 0))) {
        break;
      }
      continue;
    }

    if(msgType == REQ_QUERY) {
      QueryResult result;
      {
        // acquire lock (only while touching DB / B+ Tree/ Pager)
        lock_guard<mutex> lock(g_dbMutex);
        if(g_dbClosed) {
          break;
        }

        result = executeQuery(payload, db);
      }

      if(!sendResponse(clientFd, result)) {
        break;
      }
    } else {
      if(sendResponse(clientFd, QueryResult::error("Error: Unknown request type."))) {
        break;
      }
    }

  }

  // closes the client fd
  close(clientFd);
}


void runServer(Database *db, int port) {
  // install SIGINT hanlder 
  struct sigaction sa;
  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = handleSigint;
  sa.sa_flags = 0;
  sigaction(SIGINT, &sa, nullptr);

  // create IPv4 TCP socket
  int serverFd = socket(AF_INET, SOCK_STREAM, 0);
  if (serverFd < 0) {
    perror("socket failed");
    exit(EXIT_FAILURE);
  }

  // allow port reuse on server restart
  int opt = 1;
  if (setsockopt(serverFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
    perror("setsockopt failed");
    close(serverFd);
    exit(EXIT_FAILURE);
  }

  // 4. Bind to 0.0.0.0:<port>
  sockaddr_in address;
  memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = INADDR_ANY;
  address.sin_port = htons(static_cast<uint16_t>(port));

  if (bind(serverFd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) <
      0) {
    perror("bind failed");
    close(serverFd);
    exit(EXIT_FAILURE);
  }

  // 5. Start listening (backlog of 64 pending connections)
  if (listen(serverFd, 64) < 0) {
    perror("listen failed");
    close(serverFd);
    exit(EXIT_FAILURE);
  }

  cout << "skuDB server listening on 0.0.0.0:" << port
       << " (Press Ctrl+C to stop)" << endl;

  // 6. Accept loop
  while (!g_stopServer) {
    sockaddr_in clientAddr;
    socklen_t clientLen = sizeof(clientAddr);
    int clientFd =
        accept(serverFd, reinterpret_cast<sockaddr *>(&clientAddr), &clientLen);

    if (clientFd < 0) {
      if (errno == EINTR) {
        continue; // Woken up by SIGINT; loop condition will now exit cleanly
      }
      perror("accept failed");
      continue;
    }

    // Spawn a dedicated thread for this client connection
    thread(handleClient, clientFd, db).detach();
  }

  // 7. Graceful shutdown
  cout << "\nShutting down skuDB server..." << endl;
  close(serverFd);

  {
    lock_guard<mutex> lock(g_dbMutex);
    g_dbClosed = true;
    db->flush();
    delete db;
  }

  cout << "Database flushed and closed cleanly." << endl;
}

// ============================================================================
// MAIN REPL LOOP
// ============================================================================
int main(int argc, char *argv[]) {
  if (argc < 2) {
    cerr << "Usage:\n"
         << "  REPL mode:   " << argv[0] << " <db_file>\n"
         << "  Server mode: " << argv[0] << " <db_file> --server <port>\n";
    exit(EXIT_FAILURE);
  }

  const char *filename = argv[1];
  Database*db = new Database(filename);

  // check for server mode
  if (argc >= 4 && string(argv[2]) == "--server") {
    int port = stoi(argv[3]);
    runServer(db, port);
    return 0;
  }

  string inputBuffer = "";

  while (true) {
    cout << endl;
    printPrompt();
    readInputBuffer(inputBuffer);

    if (inputBuffer.empty())
      continue;

    if (inputBuffer[0] == '.') {
      switch (doMetaCommand(inputBuffer, db)) {
      case (MetaCommandResult::META_COMMAND_SUCCESS):
        continue;
      case (MetaCommandResult::META_COMMAND_UNRECOGNIZED_COMMAND):
        cout << "\nUnrecognized meta command '" << inputBuffer << "'" << endl;
        continue;
      }
    }

    QueryResult result = executeQuery(inputBuffer, db);
    if(result.ok) {
      for(const Row &row : result.rows) {
        row.print();
      }
      if(!result.message.empty()) {
        cout << "\n" << result.message << endl;
      }
    } else {
      cout << "\n" << result.message << endl;
    }
  }
}
