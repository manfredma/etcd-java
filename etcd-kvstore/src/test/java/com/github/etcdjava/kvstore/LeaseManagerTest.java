package com.github.etcdjava.kvstore;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.Assert.*;

public class LeaseManagerTest {

    private LeaseManager leaseManager;
    private List<String> expiredKeys;

    @Before
    public void setUp() {
        expiredKeys = Collections.synchronizedList(new ArrayList<>());
        leaseManager = new LeaseManager(key -> expiredKeys.add(key));
        leaseManager.start();
    }

    @After
    public void tearDown() {
        leaseManager.stop();
    }

    @Test
    public void testGrantAndGet() {
        leaseManager.grant("lease-1", 60);
        LeaseInfo info = leaseManager.get("lease-1");
        assertNotNull(info);
        assertEquals("lease-1", info.getLeaseId());
        assertTrue(info.remainingTtlSeconds() > 0);
    }

    @Test
    public void testAttachKey() {
        leaseManager.grant("lease-1", 60);
        leaseManager.attachKey("lease-1", "key1");
        LeaseInfo info = leaseManager.get("lease-1");
        assertTrue(info.getKeys().contains("key1"));
    }

    @Test
    public void testLeaseExpiry() throws Exception {
        leaseManager.grant("lease-short", 1);
        leaseManager.attachKey("lease-short", "mykey");

        Thread.sleep(2500);  // 等待 TTL 过期 + 检查间隔

        assertTrue(expiredKeys.contains("mykey"));
        assertNull(leaseManager.get("lease-short"));
    }

    @Test
    public void testRevoke() {
        leaseManager.grant("lease-1", 60);
        leaseManager.attachKey("lease-1", "key1");
        List<String> revokedKeys = leaseManager.revoke("lease-1");
        assertEquals(1, revokedKeys.size());
        assertEquals("key1", revokedKeys.get(0));
        assertNull(leaseManager.get("lease-1"));
    }

    @Test
    public void testKeepAlive() throws Exception {
        leaseManager.grant("lease-1", 2);
        Thread.sleep(1000);
        leaseManager.keepAlive("lease-1");
        Thread.sleep(1500);  // 没有 KeepAlive 的话 2s 已过期
        assertNotNull(leaseManager.get("lease-1"));  // 续约后还活着
    }
}
