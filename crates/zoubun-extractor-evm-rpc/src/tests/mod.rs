//! Tests of the tables as other crates see them: Arrow schemas, batches and signed batches. And of
//! what is refused on the way there: the JSON of a node, and the token of a boundary. And of
//! the order in which history is read.

mod check_window;
mod decode;
mod fixtures;
mod frontier;
mod numeric;
mod records;
mod restarts;
mod schemas;
mod weights;
