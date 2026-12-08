package StockMatchingEngine;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
public final class StockExecutionPipeline {
 private final Stock stock; private final BlockingQueue<ExchangeCommand> queue;
 private final MatchingStrategy strategy; private final ExecutionRepository repository;
 private final OrderBook book=new OrderBook(); private final ReentrantLock admission=new ReentrantLock();
 private final CountDownLatch done=new CountDownLatch(1);
 private final LongAdder accepted=new LongAdder(),rejected=new LongAdder(),processed=new LongAdder(),trades=new LongAdder();
 private volatile PipelineStatus status=PipelineStatus.RUNNING; private volatile Throwable failure;
 private long orderSequence,tradeSequence;
 public StockExecutionPipeline(Stock stock,int capacity,MatchingStrategy strategy,ExecutionRepository repository){
  this.stock=Objects.requireNonNull(stock); this.queue=new ArrayBlockingQueue<>(capacity); this.strategy=Objects.requireNonNull(strategy); this.repository=Objects.requireNonNull(repository);
  Thread.ofVirtual().name("matching-"+stock.symbol()).start(this::run);
 }
 public OrderId accept(long customer,Side side,long price,long qty){
  admission.lock();try{
   if(status!=PipelineStatus.RUNNING || failure!=null || queue.remainingCapacity()==0){rejected.increment();throw new RejectedExecutionException("pipeline unavailable or full");}
   OrderId id=new OrderId(stock.id(),orderSequence=Math.incrementExact(orderSequence));
   Order o=new Order(id,customer,side,price,qty,qty,Status.ACCEPTED);
   repository.accept(o); queue.add(new PlaceOrderCommand(o));accepted.increment();return id;
  }finally{admission.unlock();}
 }
 private void run(){
  try{while(true){
   ExchangeCommand cmd=queue.poll(50,TimeUnit.MILLISECONDS);
   if(cmd!=null){var result=strategy.match(cmd.order(),book,()->tradeSequence=Math.incrementExact(tradeSequence));repository.commit(result);trades.add(result.trades().size());processed.increment();}
   else if(status==PipelineStatus.DRAINING && queue.isEmpty()){status=PipelineStatus.STOPPED;return;}
  }}catch(Throwable t){failure=t;admission.lock();try{status=PipelineStatus.FAILED;}finally{admission.unlock();}if(t instanceof InterruptedException)Thread.currentThread().interrupt();if(t instanceof Error e)throw e;}
  finally{done.countDown();}
 }
 public void drain(){admission.lock();try{if(status==PipelineStatus.RUNNING)status=PipelineStatus.DRAINING;}finally{admission.unlock();}}
 public boolean await(long nanos)throws InterruptedException{return done.await(Math.max(0,nanos),TimeUnit.NANOSECONDS);}
 public void checkHealthy(){if(failure!=null)throw new IllegalStateException("pipeline failed",failure);}
 public Order get(OrderId id){checkHealthy();return repository.get(id);}
 public List<Trade> trades(OrderId id){checkHealthy();return repository.trades(id);}
 public PipelineMetrics metrics(){return new PipelineMetrics(accepted.sum(),rejected.sum(),processed.sum(),trades.sum(),queue.size(),status);}
}
