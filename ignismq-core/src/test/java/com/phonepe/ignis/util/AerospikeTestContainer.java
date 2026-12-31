/**
 * Copyright (c) 2026 Original Author(s), PhonePe India Pvt. Ltd.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.phonepe.ignis.util;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.Host;
import com.aerospike.client.policy.ClientPolicy;
import com.github.dockerjava.api.model.Capability;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.awaitility.Awaitility;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.HostPortWaitStrategy;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * One Aerospike container per test JVM, started on first use. Plain Testcontainers, as in Magazine.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class AerospikeTestContainer {

    public static final String NAMESPACE = "ignismq";
    private static final String IMAGE = "aerospike/aerospike-server-enterprise:6.2.0.7";
    private static final int SERVICE_PORT = 3000;

    public static String host() {
        return Holder.CONTAINER.getHost();
    }

    public static int port() {
        return Holder.CONTAINER.getMappedPort(SERVICE_PORT);
    }

    private static GenericContainer<?> start() {
        final GenericContainer<?> container = new GenericContainer<>(DockerImageName.parse(IMAGE))
                .withExposedPorts(SERVICE_PORT)
                .withEnv("NAMESPACE", NAMESPACE)
                .withEnv("SERVICE_PORT", String.valueOf(SERVICE_PORT))
                .withEnv("MEM_GB", "1")
                .withEnv("STORAGE_GB", "1")
                .withCreateContainerCmdModifier(cmd -> cmd.withCapAdd(Capability.NET_ADMIN))
                .waitingFor(new HostPortWaitStrategy())
                .withStartupTimeout(Duration.ofSeconds(300));
        container.start();
        // The port opens before Aerospike accepts clients.
        final Host host = new Host(container.getHost(), container.getMappedPort(SERVICE_PORT));
        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200))
                .ignoreExceptionsInstanceOf(AerospikeException.class)
                .until(() -> {
                    new AerospikeClient(new ClientPolicy(), host).close();
                    return true;
                });
        return container;
    }

    private static final class Holder {
        private static final GenericContainer<?> CONTAINER = start();
    }
}
