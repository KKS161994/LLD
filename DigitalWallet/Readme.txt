Problem Statement
Design and implement a digital wallet system that allows users to 
create wallets, add money, transfer money between wallets, and view their transaction history.

The system must maintain accurate wallet balances and prevent invalid financial transactions.

You may ask clarifying questions before proceeding with your design


Actor 
User 
wallet


Clarifying questions

Are we suporting different currency
Can user have multiple wallet
Can single wallet be associated to multiple user 
Can we have wallet with Zero 
Do we need to support concurrent or multithreading 
When we say transaction history so ideally we neeed something 
Can we have transaction failures as well
SInce its financial application we going to have entrire transaction as atmoic 
ie credit and debit inside same transaction
Should we account for failure say a got credited but b never receives
Hence how would reconcillation take place
Transaction will have statues Created, Debited, Credited Successful Failed 
Transaction history should also have proper records as well 
If multiple wallet for different currency are there can we transfer money from one wallet to another
but this would require conversion and we should skip this for now 

We should ideally use DDD domain driven design for such appliation but 
due to time constraint i am going ahead with normal design


User A -> 50 rs to USer B

so 

User A     debit 50  transactiondId
User B     credit 50 transactionId same as above 



Reply 

Good. You've identified the most important financial correctness requirement: **a transfer must not create or destroy money.**

Your clarification questions are appropriate for an SDE3 interview. I'll answer them as the interviewer without designing the solution for you.

## **Interviewer responses**

| Your question                            | Requirement                                                                |
| ---------------------------------------- | -------------------------------------------------------------------------- |
| Multiple currencies?                     | No. INR only.                                                              |
| Multiple wallets per user?               | No. One wallet per user.                                                   |
| Shared wallet across users?              | No. Each wallet has exactly one owner.                                     |
| Can a wallet have zero balance?          | Yes. New wallets start at ₹0.                                              |
| Multithreading?                          | No. Single-threaded implementation for this round.                         |
| Transaction history?                     | Yes. Users can retrieve transactions involving their wallet.               |
| Failed transactions in history?          | Yes. Record failed transfer attempts as well as successful transfers.      |
| Atomic debit and credit?                 | Yes. Either both balance changes succeed or neither does.                  |
| What if debit succeeds but credit fails? | The operation must restore the original balances before reporting failure. |
| Reconciliation?                          | Not required. Everything is in memory and executes synchronously.          |
| Cross-currency transfers?                | Out of scope.                                                              |
| DDD?                                     | Not required. Prefer a straightforward, maintainable design.               |

## **Transaction lifecycle**

Your proposed states were:

`CREATED → DEBITED → CREDITED → SUCCESSFUL`

For this exercise, these can be internal processing stages, but **a transaction must never be exposed as successful until both balance updates have completed**.

We will support successful and failed transactions in history.

## **Your example**

User A transfers ₹50 to User B.

User A

## **−₹50**

Debit

User B

## **+₹50**

Credit

Same transaction ID

Both balance changes succeed together, or neither takes effect.

Your idea of associating both debit and credit with the same transaction ID is sound.

One distinction: a **transaction** represents the overall transfer; a **debit or credit entry** represents its effect on an individual wallet. You can decide whether separate entries are necessary in your implementation.

## **Two important clarifications you missed**

These are core requirements, not optional production extensions.

1. **Insufficient funds:** A wallet cannot have a negative balance. Reject transfers exceeding the available balance.
2. **Duplicate transfer requests:** Clients may retry a request after a timeout. Support an idempotency key so the same transfer request cannot move money twice. Reusing a key with different transfer details must be rejected.

We will not implement external payment gateways, distributed transactions, or persistence.

### **Next phase: Your design**

You have approximately 45–50 minutes remaining in the mock.

Please walk me through:

- Classes and their responsibilities.
- Public API method signatures.
- Data structures for wallets and transaction history.
- How you will enforce atomicity and idempotency.

**Don't write code yet.** Present your design first, and I'll evaluate it before you implement.




Class 

User 
id
name 
email 


Wallet 
userId 
Money balance


Money
val
add
remove


Transaction 
id
status
balanceTransfer
updateStatus()
listOfUpdates
rollbackTransaction(){
WIll rollback transaction one by one 
}


Transaction history
tansaction id  -> List of history update with particular transaction

updateTransaction -> (status update, timestamp, transactiondId)



Ledger

User id ->List(type    amount timestamp)


WalletService 

createWallet(userId, email, name , balance)
{


}
return wallet id


getWallet(userid )

transfer(user a , user b, balance){
// Prohibit self transfer
// only allow if money exist and user exist
// create a transaction
// debit money -> update transaction -> credit money -> upate transaction -> ledger update -> completed(atomic in nature)

}


getBalance(user id,wallet id)


getHistory(user id )



