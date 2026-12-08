# **LLD 4 — Stock Exchange Matching Engine**

**Language:** Java 21

**Time limit:** 60 minutes

## **Problem statement**

Design and implement a thread-safe stock exchange matching engine that accepts buy and sell orders and matches them according to price-time priority.

## **Interview schedule**

| Stage                               | Duration |
| ----------------------------------- | -------- |
| Requirement discovery               | 5 min    |
| Behaviours, relationships and state | 5 min    |
| Technical design and dry run        | 5 min    |
| Implementation                      | 30 min   |
| Testing                             | 10 min   |
| Trade-offs and evaluation           | 5 min    |

We will strictly enforce the 15-minute design cutoff and the 60-minute interview deadline.

I will act as the interviewer and only answer what you ask. No unsolicited design or implementation hints.

## **Interview started**

| Milestone                    | Deadline (IST) |
| ---------------------------- | -------------- |
| Start                        | 15:14:15       |
| Requirements frozen          | 15:19:15       |
| Behaviour modelling complete | 15:24:15       |
| Design complete              | 15:29:15       |
| Implementation complete      | 15:59:15       |
| Testing complete             | 16:09:15       |
| Interview ends               | 16:14:15       |

Elapsed: 00:00 · Remaining: 60:00

**Stage 1 — Requirement discovery.**

You may begin asking your clarification questions.


Do we only have predefined lsit of stock for which user can sell or buy

Is there threshold to which user can sell or buy

There are 2 rules ie market rate or max or min threshold for seller and buyer what what do we want to keep

Are we supporting a single currency for now 

Any ways its asynchornous so want to know like 
First is price then is time for buyer and for seller whose ever price is minimum which matcher the buyer

SO when a stock matches what do we need to do are we creating transaction record 

Can we assume if buyer is buying he does have amount he want to buy for 

Ideally its continuous ongoing process so say eerytimg a new stock comes existing buyer for that stock should be notified
and whoever came which matches expectation then we hsould be good 

Are considering about concurreny like multiple user can seel same stocks at same time

For buyer ti concerns me if two people come at same time for buyding stock then one with least id should buy it

Clarification	Interviewer response
Predefined list of stocks?	Yes. Fixed list of supported stock symbols.
Maximum/minimum trading quantity?	Positive integer quantity. No additional limits.
Market and limit orders?	Support limit orders only for the MVP.
Single currency?	Yes.
Buyer price threshold?	Maximum price the buyer is willing to pay.
Seller price threshold?	Minimum price the seller is willing to accept.
Matching priority?	Highest-priced buyer and lowest-priced seller. For equal prices, earliest accepted order wins.
Transaction record?	Yes. Record every successful trade.
Buyer has sufficient funds?	Assume yes.
Seller owns sufficient stocks?	Assume yes.
Continuous matching?	Yes. Every incoming order triggers matching against eligible outstanding orders.
Notify buyers when a sell order arrives?	No. The engine automatically performs matching.
Concurrent order submissions?	Yes. Multiple users can submit orders for the same stock concurrently.
Simultaneous orders?	Use the engine's acceptance sequence to determine priority, not user ID. An increasing order ID can represent that sequence.


getStocks()

getStockst() -> sellStock(id,quantity) - add to stock queue(can be priority queue for now ) -> consumer keeps observing 
for it -> as soon as stocks are recived consumer waiting for that order will get the order that matches limit and came 
first

we are asumming partial deduction for now
Say buy request was for 5 but we only have 2 then we buy 3 and order of 3 is placed again

buyOrder() -> places it in queue for getting stocks 
sorted by prices and then time so as to get min order request 

ideally we get all order which satisfies current ask for stock and the one which cam first gets fulfilled 


Order
(qty,min ask price, id, status,type(Sell or buy))


ConsumerService
getStocks -> return stock symbol and there id
sellStock -> create Order send it to Stock service
buyStock -.create Order send it to Stock service


StockService
Map<Stocks>
List<Stock>

createOrder() -> if buy order add it to buyQueue else to sell queu

Buy queu<Stock id, Queue<Order>>
Sell queu<Stock id, Queue<Order>>
For each stock we can have lock 

Which keep on waiting untill a stock comes or request to buy comes 
So ideally request stock id lock and sell stock id lock should be different 
Ideally a priority queu observe a priority queu and vicevers


Order 
stock id 
quty
Type 


Priority	Functionality
P0	Submit buy and sell orders
P0	Price-time priority
P0	Full and partial execution
P0	Concurrent order submission
P0	Trade record generation
P0	Query order status
P0	Query order trade history
P1	Cancel outstanding orders
P1	Modify existing orders
P1	Market orders
P1	Execution notifications