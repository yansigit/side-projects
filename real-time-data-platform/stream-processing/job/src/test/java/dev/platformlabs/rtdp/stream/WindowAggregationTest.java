package dev.platformlabs.rtdp.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

/** AggregateFunction contract for the payment window. No cluster, no Kafka. */
public class WindowAggregationTest {
    private static PaymentEvent event(String method, String status, long cents, long ingestMs) {
        PaymentEvent e = new PaymentEvent();
        e.method = method;
        e.status = status;
        e.amountCents = cents;
        e.ingestMs = ingestMs;
        e.op = "c";
        return e;
    }

    @Test
    public void addCountsSumAndKeepsIdentity() {
        WindowAggregation.Sum sum = new WindowAggregation.Sum();
        WindowAggregation.Acc acc = sum.createAccumulator();
        sum.add(event("card", "captured", 100, 10), acc);
        sum.add(event("card", "captured", 40, 25), acc);
        assertEquals(2, acc.count);
        assertEquals(140, acc.amountCents);
        assertEquals(25, acc.lastIngestMs);
        assertEquals("card", acc.method);
        assertEquals("captured", acc.status);
    }

    @Test
    public void mergeCopiesIdentityWhenLeftAccumulatorIsEmpty() {
        WindowAggregation.Sum sum = new WindowAggregation.Sum();
        WindowAggregation.Acc left = sum.createAccumulator();
        WindowAggregation.Acc right = sum.createAccumulator();
        sum.add(event("wallet", "refunded", 7, 50), right);
        sum.add(event("wallet", "refunded", 3, 40), right);
        sum.merge(left, right);
        assertEquals(2, left.count);
        assertEquals(10, left.amountCents);
        assertEquals(50, left.lastIngestMs);
        assertEquals("wallet", left.method);
        assertEquals("refunded", left.status);
    }

    @Test
    public void mergeKeepsLeftIdentityWhenBothSidesHaveEvents() {
        WindowAggregation.Sum sum = new WindowAggregation.Sum();
        WindowAggregation.Acc left = sum.createAccumulator();
        WindowAggregation.Acc right = sum.createAccumulator();
        sum.add(event("card", "captured", 5, 10), left);
        sum.add(event("card", "captured", 9, 80), right);
        sum.merge(left, right);
        assertEquals(2, left.count);
        assertEquals(14, left.amountCents);
        assertEquals(80, left.lastIngestMs);
        assertEquals("card", left.method);
        assertEquals("captured", left.status);
    }

    @Test
    public void mergeOfTwoEmptyAccumulatorsStaysEmpty() {
        WindowAggregation.Sum sum = new WindowAggregation.Sum();
        WindowAggregation.Acc left = sum.createAccumulator();
        sum.merge(left, sum.createAccumulator());
        assertEquals(0, left.count);
        assertEquals(0, left.amountCents);
        assertNull(left.method);
        assertNull(left.status);
    }
}
