package dev.platformlabs.rtdp.stream;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Incremental count/sum per pane plus a per-window firing counter kept in window state. */
public final class WindowAggregation {
    private WindowAggregation() {}

    public static class Acc {
        public long count;
        public long amountCents;
        public long lastIngestMs;
        public String method;
        public String status;
    }

    public static class Sum implements AggregateFunction<PaymentEvent, Acc, Acc> {
        @Override public Acc createAccumulator() { return new Acc(); }
        @Override public Acc add(PaymentEvent e, Acc a) {
            a.count++;
            a.amountCents += e.amountCents;
            a.lastIngestMs = Math.max(a.lastIngestMs, e.ingestMs);
            a.method = e.method;
            a.status = e.status;
            return a;
        }
        @Override public Acc getResult(Acc a) { return a; }
        @Override public Acc merge(Acc a, Acc b) {
            // An empty left accumulator has no method/status. Tumbling windows
            // usually only call add(), but AggregateFunction.merge is part of
            // the contract (recovery and combining). Leaving method null here
            // emits a pane that cannot be joined back to its key.
            if (a.count == 0 && b.count > 0) {
                a.method = b.method;
                a.status = b.status;
            }
            a.count += b.count;
            a.amountCents += b.amountCents;
            a.lastIngestMs = Math.max(a.lastIngestMs, b.lastIngestMs);
            return a;
        }
    }

    public static class Emit extends ProcessWindowFunction<Acc, WindowResult, String, TimeWindow> {
        private final ValueStateDescriptor<Integer> firings = new ValueStateDescriptor<>("firings", Integer.class);

        @Override
        public void process(String key, Context ctx, Iterable<Acc> in, Collector<WindowResult> out) throws Exception {
            Acc a = in.iterator().next();
            ValueState<Integer> state = ctx.windowState().getState(firings);
            int firing = state.value() == null ? 1 : state.value() + 1;
            state.update(firing);
            WindowResult r = new WindowResult();
            r.windowStart = ctx.window().getStart();
            r.windowEnd = ctx.window().getEnd();
            r.method = a.method;
            r.status = a.status;
            r.count = a.count;
            r.amountCents = a.amountCents;
            r.firing = firing;
            r.lastIngestMs = a.lastIngestMs;
            r.emittedMs = System.currentTimeMillis();
            out.collect(r);
        }

        @Override
        public void clear(Context ctx) throws Exception {
            ctx.windowState().getState(firings).clear();
        }
    }
}
