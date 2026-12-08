package StockMatchingEngine;

public record PipelineMetrics(long accepted,long rejected,long processed,long trades,int queueDepth,PipelineStatus status) {}
