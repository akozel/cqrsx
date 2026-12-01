# Why CRUD is not enough

CRUD is four operations on one entity: create, read, update, delete. Here they are for a student.

<CrudSlides />

Whatever the operation, every field belongs to one entity, and the entity lives in one table. A student
refers to its `group`, but no operation touches that table.

## A business does not think in CRUD

A business process does not fit into four operations. A business thinks in other terms: place an order,
add an item, take a payment, reserve the goods. None of them is a create, an update or a delete of one
row.
