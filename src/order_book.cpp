#include "tachyon/order_book.hpp"

#include "tachyon/events.hpp"

namespace tachyon {

// Explicit instantiation: compiles every OrderBook member for SpanSink as
// part of the library, under the project's full warning set, in every
// preset. Without it, a template member that nothing calls yet would never be
// compiled at all. Callers still instantiate OrderBook with their own sinks
// as usual.
template class OrderBook<SpanSink>;

}  // namespace tachyon
