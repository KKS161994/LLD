package StockMatchingEngine;

import java.util.*;
import java.util.function.Function;
public final class PipelineRegistry {
 private final Map<Integer,StockExecutionPipeline> pipelines;
 public PipelineRegistry(List<Stock> stocks,Function<Stock,StockExecutionPipeline> factory){
  var ids=new HashSet<Integer>();for(Stock s:stocks){Objects.requireNonNull(s.symbol());if(!ids.add(s.id()))throw new IllegalArgumentException("duplicate stock");}
  var map=new HashMap<Integer,StockExecutionPipeline>();try{for(Stock s:stocks)map.put(s.id(),factory.apply(s));}catch(RuntimeException|Error e){map.values().forEach(StockExecutionPipeline::drain);throw e;}pipelines=Map.copyOf(map);
 }
 public StockExecutionPipeline get(int id){var p=pipelines.get(id);if(p==null)throw new NoSuchElementException("stock "+id);return p;}
 public Collection<StockExecutionPipeline> all(){return pipelines.values();}
}
