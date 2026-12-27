/*
 * Copyright 2016-2021 The jetcd authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.etcd.jetcd.impl;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.etcd.jetcd.Client;
import io.etcd.jetcd.Lease;
import io.etcd.jetcd.lease.LeaseGrantResponse;
import io.etcd.jetcd.options.LeaseOption;
import io.etcd.jetcd.test.EtcdClusterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@Timeout(90)
class ManualRenewalLiveTest {
    @RegisterExtension
    static final EtcdClusterExtension CLUSTER = EtcdClusterExtension.builder()
        .withNodes(3).withMountDirectory(false).build();

    // The grant uses a separate client, so the two loopback endpoints see only manual renewals.
    @ParameterizedTest
    @CsvSource({ "0,false", "1,false", "0,true", "1,true" })
    void retryBudgetControlsFailoverOnNewAndReusedStreams(int retries, boolean reuse) throws Exception {
        try (var a = new Member(CLUSTER.clientEndpoints().get(0));
            var b = new Member(CLUSTER.clientEndpoints().get(1));
            Client admin = TestUtil.client(CLUSTER).build();
            Client caller = Client.builder(a.address(), b.address()).retryMaxAttempts(retries).retryDelay(80).build()) {
            var owner = admin.getLeaseClient();
            var grant = owner.grant(30).get(5, TimeUnit.SECONDS);
            var lease = caller.getLeaseClient();
            try {
                if (reuse) {
                    assertThat(lease.keepAliveOnce(grant.getID()).get(5, TimeUnit.SECONDS).getID()).isEqualTo(grant.getID());
                }
                // Only the first member to see the next request cuts its connection.
                var cut = new AtomicBoolean(true);
                a.cut = cut;
                b.cut = cut;
                var call = lease.keepAliveOnce(grant.getID());
                if (retries == 0) {
                    assertThatThrownBy(() -> call.get(8, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
                } else {
                    var reply = call.get(8, TimeUnit.SECONDS);
                    assertThat(reply.getID()).isEqualTo(grant.getID());
                    assertThat(reply.getTTL()).isEqualTo(grant.getTTL());
                }
                assertThat(cut).isFalse();
                assertThat(a.cuts.get() + b.cuts.get()).isEqualTo(1);
                var other = a.cuts.get() == 0 ? a : b;
                assertThat(other.streams.get()).as("alternate member's LeaseKeepAlive streams").isEqualTo(retries);
            } finally {
                owner.revoke(grant.getID()).get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void sharesOneStreamWithoutAutonomousRenewalsOrRevocation() throws Exception {
        try (var endpoint = new Member(CLUSTER.clientEndpoints().getFirst());
            Client admin = TestUtil.client(CLUSTER).build()) {
            Lease owner = admin.getLeaseClient();
            var grants = new ArrayList<LeaseGrantResponse>();
            try {
                for (int i = 0; i < 500; i++) {
                    grants.add(owner.grant(40 + i % 7).get(5, TimeUnit.SECONDS));
                }
                try (Client client = Client.builder(endpoint.address()).build()) {
                    var renewals = client.getLeaseClient();
                    checkRound(renewals, grants);
                    var shortLease = owner.grant(3).get(5, TimeUnit.SECONDS);
                    assertThat(renewals.keepAliveOnce(shortLease.getID()).get(5, TimeUnit.SECONDS).getTTL())
                        .isEqualTo(shortLease.getTTL());
                    // No more calls for this ID. It must expire even while the stream is open.
                    await().atMost(Duration.ofSeconds(15)).until(() -> owner.timeToLive(shortLease.getID(), LeaseOption.DEFAULT)
                        .get(3, TimeUnit.SECONDS).getTTL() == -1);
                    checkRound(renewals, grants);
                    assertThat(endpoint.streams.get()).isOne();
                }
                for (var g : grants) {
                    assertThat(owner.timeToLive(g.getID(), LeaseOption.DEFAULT).get(5, TimeUnit.SECONDS).getTTL())
                        .isPositive();
                }
            } finally {
                for (var grant : grants) {
                    owner.revoke(grant.getID()).get(5, TimeUnit.SECONDS);
                }
            }
        }
    }

    private static void checkRound(Lease client, List<LeaseGrantResponse> grants) throws Exception {
        var pending = grants.stream().map(g -> client.keepAliveOnce(g.getID())).toList();
        for (int i = 0; i < grants.size(); i++) {
            var reply = pending.get(i).get(10, TimeUnit.SECONDS);
            assertThat(reply.getID()).isEqualTo(grants.get(i).getID());
            assertThat(reply.getTTL()).isEqualTo(grants.get(i).getTTL());
        }
    }

    // Transparent h2c relay for this test's local containers. Only inspect frame metadata.
    // Cut a connection when the renewal is in flight, before forwarding its DATA to etcd.
    private static final class Member implements Closeable {
        final AtomicInteger streams = new AtomicInteger();
        final AtomicInteger cuts = new AtomicInteger();
        volatile AtomicBoolean cut = new AtomicBoolean();
        final ServerSocket local;
        final Set<Socket> sockets = ConcurrentHashMap.newKeySet();

        Member(URI member) throws IOException {
            local = new ServerSocket(0, 8, InetAddress.getLoopbackAddress());
            Thread.startVirtualThread(() -> {
                while (!local.isClosed()) {
                    try {
                        Socket front = local.accept();
                        sockets.add(front);
                        Thread.startVirtualThread(() -> forward(front, member));
                    } catch (IOException e) {
                        if (!local.isClosed()) {
                            throw new AssertionError(e);
                        }
                    }
                }
            });
        }

        URI address() throws URISyntaxException {
            return new URI("http", null, local.getInetAddress().getHostAddress(), local.getLocalPort(), null, null, null);
        }

        private void forward(Socket front, URI member) {
            try (front; Socket back = new Socket(member.getHost(), member.getPort())) {
                Thread.startVirtualThread(() -> {
                    try {
                        back.getInputStream().transferTo(front.getOutputStream());
                    } catch (IOException ignored) {
                        // Expected when the test disconnects a member.
                    } finally {
                        TestUtil.closeQuietly(front);
                    }
                });
                var in = front.getInputStream();
                var out = back.getOutputStream();
                out.write(in.readNBytes(24));
                while (!front.isClosed()) {
                    var header = in.readNBytes(9);
                    if (header.length != 9) {
                        return;
                    }
                    int size = (header[0] & 255) << 16 | (header[1] & 255) << 8 | (header[2] & 255);
                    var body = in.readNBytes(size);
                    if (header[3] == 1) {
                        streams.incrementAndGet();
                    }
                    if (header[3] == 0 && size > 0 && cut.compareAndSet(true, false)) {
                        cuts.incrementAndGet();
                        return;
                    }
                    out.write(header);
                    out.write(body);
                }
            } catch (IOException ignored) {
                // Connection teardown.
            } finally {
                sockets.remove(front);
            }
        }

        @Override
        public void close() throws IOException {
            local.close();
            sockets.forEach(TestUtil::closeQuietly);
        }
    }
}
