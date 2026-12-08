package StockMatchingEngine;

import java.util.List;
/** One consistency boundary for order snapshots and trades. */
public interface ExecutionRepository {
 void accept(Order order); void commit(MatchResult result); Order get(OrderId id); List<Trade> trades(OrderId id);
}
