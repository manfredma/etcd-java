package com.github.etcdjava.kvstore;

import org.junit.Before;
import org.junit.Test;
import java.util.*;
import static org.junit.Assert.*;

public class TxnProcessorTest {

    private MVCCStore mvccStore;
    private TxnProcessor processor;

    @Before
    public void setUp() {
        mvccStore = new MVCCStore();
        processor = new TxnProcessor(mvccStore);
    }

    @Test
    public void testTxnSuccessPath() {
        mvccStore.put("lock", "", null);
        TxnCompare compare = new TxnCompare();
        compare.setKey("lock");
        compare.setField(TxnCompare.Field.VALUE);
        compare.setOp(TxnCompare.Op.EQUAL);
        compare.setValue("");

        TxnOp putOp = new TxnOp();
        putOp.setType(TxnOp.OpType.PUT);
        putOp.setKey("lock");
        putOp.setValue("owner1");

        TxnRequest req = new TxnRequest();
        req.setCompare(Collections.singletonList(compare));
        req.setSuccess(Collections.singletonList(putOp));
        req.setFailure(Collections.emptyList());

        boolean succeeded = processor.process(req);
        assertTrue(succeeded);
        assertEquals("owner1", mvccStore.get("lock").getValue());
    }

    @Test
    public void testTxnFailurePath() {
        mvccStore.put("lock", "owner1", null);
        TxnCompare compare = new TxnCompare();
        compare.setKey("lock");
        compare.setField(TxnCompare.Field.VALUE);
        compare.setOp(TxnCompare.Op.EQUAL);
        compare.setValue("");  // 条件不满足

        TxnOp putOp = new TxnOp();
        putOp.setType(TxnOp.OpType.PUT);
        putOp.setKey("lock");
        putOp.setValue("owner2");

        TxnRequest req = new TxnRequest();
        req.setCompare(Collections.singletonList(compare));
        req.setSuccess(Collections.singletonList(putOp));
        req.setFailure(Collections.emptyList());

        boolean succeeded = processor.process(req);
        assertFalse(succeeded);
        assertEquals("owner1", mvccStore.get("lock").getValue());  // 未被修改
    }
}
