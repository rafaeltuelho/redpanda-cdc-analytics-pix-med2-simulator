# Demo pitch

## Opening line
Opening line.
Hi everyone!
Today I wanna show how Redpanda Data Platform can be used to streamline financial transactions in a very specific scenario.

The use case I chose to showcase Redpanda Data Platform capabilities is based on a specific "funds recovery mechanism" that is part of the "centralized instant payment system" implemented in Brasil.

Brazil has a massive centralized Instant Payment System called PIX.

> PIX is not an acronym, it is the brand name given to the system back in the day.

The reason I'm using PIX as a use case is that,
 * first I use it personally to do payments and transfer money inside Brasil.
 * second its because its is a massive payment system used by millions of people every day, processing billions of transactions monthly. Its scale is massive which makes a perfect fit for data streaming platforms like Redpanda.

The "funds recovery mechanism" I will be alluding to during this demo exercise is called MED "Mecanismo Especial de Devolução". In English it translates to _"Especial Refund Mechanism"_. It is applied whenever a person notify its bank of a possible scam or fraud event. Let's say a fake seller request a payment transaction using the PIX system.

----
Before I move on, a disclaimer.
Everything that I will be showing here about PIX and the Brazilian payment system is based on public information found on the Internet like in the Banco Central website. The scenario I will be showing here is based on my personal interpretation of the system and it does not represent the real architecture or implementation details used in real life.
----

Quick background on the MED mechanism.

"The MED (Special Return Mechanism) is the set of rules from the Central Bank of Brazil that allows for the recovery of Pix funds in cases of fraud, scams, coercion, or operational failure.

Why the MED changed: the problem that version 2.0 solves

In the previous model (MED 1.0), blocking and returning funds only occurred in the first account that received the victim's money. Because fraudsters disperse the funds in a few minutes, spreading the value across multiple "mule" accounts, the money rarely remained in the first account when the victim managed to react.

The result was low effectiveness: according to the Central Bank, in 2025, on average, only about 9.3% of the disputed amount was recovered.

MED 2.0 addresses exactly this point: it tracks the money's path beyond the first account, mapping subsequent transactions and allowing for blocks at multiple layers of the chain."
