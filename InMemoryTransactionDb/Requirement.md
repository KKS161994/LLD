# In-Memory Transaction DB

<!-- Write requirements here -->
Yes. For the MVP, support create, read and update. Deletion can be an extension.

### **Functional requirements**

| Operation         | Expected behaviour                        |
| ----------------- | ----------------------------------------- |
| `put(key, value)` | Create or overwrite a key                 |
| `get(key)`        | Retrieve a value                          |
| `begin()`         | Start a transaction                       |
| `commit()`        | Commit all transaction changes atomically |
| `rollback()`      | Discard all transaction changes           |

### **ACID requirements**

| Property    | Required | Expected guarantee                                      |
| ----------- | -------- | ------------------------------------------------------- |
| Atomicity   | Yes      | Either all transaction writes succeed or none do.       |
| Consistency | Yes      | Database invariants remain valid; no lost updates.      |
| Isolation   | Yes      | Serializable isolation between concurrent transactions. |
| Durability  | No       | Data loss on JVM termination is acceptable.             |

Additional transaction semantics:

- A transaction can access multiple keys.
- A transaction must see its own uncommitted writes.
- Other transactions must not see uncommitted writes.
- Standalone operations are implicitly committed transactions.
- Nested transactions are out of scope.

The concurrency control mechanism is your design decision.

Interview clock · 14:38:27 IST

Elapsed

## **06:52**

Remaining

## **53:08**



| Operation         | Expected behaviour                        |
| ----------------- | ----------------------------------------- |
| `put(key, value)` | Create or overwrite a key                 |
| `get(key)`        | Retrieve a value                          |
| `begin()`         | Start a transaction                       |
| `commit()`        | Commit all transaction changes atomically |
| `rollback()`      | Discard all transaction 

key,KeyedValue(;lock,key,value, version)

get() -> return value if exist 

begin() -> creates a transaction

Transaction has multipl records ie what it has done so far

And in case of commit we write all changes to db 

and in case of roll back 

So basically we end up creating result object and add it 
to operation list 

and in case of roll back() nothingn should be done 
in case of commit it will be written to db