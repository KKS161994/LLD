Design an emergency department management system for a hospital.

basicallty a patient will come and wait for doctor 

Since we are designing emergency we can skip department for now

Considering there are n doctor 


Patient 
type{CRITICAL, MEDIUM,LOW} 
name{ } 
age 
id
timeinterval required for treatment

Doctor 
id
name 
state{AVAILABLE,UNAVAILBLE , OCCUPIED}


PAtient comes 
Puts a request for urgent treatement


Even low priority shouldnt starve for ever 

WE need to save records for treatment

After aptient is treated doctor can pick up other patient in case of no patient we can wait 

Also there are chances for stravation of low priroity patients but we can skip them for now 

we are assuming multiconcurrency


Invairaint

A single patient can only place a single request at given point of time

A single doctor can only treeat one patient at a given time

Same patient cannot be sassgined to two doctor at same time 

We are assumming for now that if patient is being treated after4 treatment interval he will be done treated

Every treatment record should matter 



Patient
id 
name 
severity 
treatmrentInterval
arrivaltime


Doctor
id 
state 
name 

EmergencySystem
requestDoctor 