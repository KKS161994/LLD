Design an in-memory inventory reservation system that allows customers to reserve products,
confirm purchases, cancel reservations, and automatically release inventory when reservations
expire. The system must support concurrent requests without overselling.




client 

1: Inventoyr and replenish are in scope

Your question	Requirement
Track items sold?	Yes, maintain confirmed sales records
Single or multiple warehouses?	Single warehouse
What history?	Reservation creation, confirmation, cancellation, expiry, and inventory replenishment
Reservation expiry?	Configurable, default 15 minutes
Cart required?	No
Order required?	A reservation can represent the pending purchase; no separate Order class is required
Multiple products per reservation?	Yes
Inventory listing?	Yes, list products and their available quantities
Each product has a price.

Prices can change when warehouse inventory is updated or independently by an authorized operator.
The price is locked when the reservation is created.
If the product price changes during the 15-minute reservation period, the customer's reserved price remains unchanged.
For multiple products, the reservation stores each item's quantity and locked unit price.
Discounts, taxes, and refunds are out of scope.



Status

Created 
PENDING 
SUCESS
FAILED 



Item

id 
available 
reserved 
sold
price

book(qty)

InventoryService
map<itemId, Item>
addItemToStock


Reservation

id
requiredItems 
List<items>
total_price 
status


Payment
id 
Amount



Record 
Reervation, Payment, status

Reservations service 
addItem
createReservation
cancelReseervation
confirmPayment

