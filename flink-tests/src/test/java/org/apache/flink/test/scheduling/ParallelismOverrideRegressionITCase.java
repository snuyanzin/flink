/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.test.scheduling;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.JobManagerOptions.SchedulerType;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.PipelineOptions.ForwardEdgeParallelismMismatchMode;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator;
import org.apache.flink.streaming.util.TestStreamEnvironment;
import org.apache.flink.testutils.junit.extensions.parameterized.Parameter;
import org.apache.flink.testutils.junit.extensions.parameterized.ParameterizedTestExtension;
import org.apache.flink.testutils.junit.extensions.parameterized.Parameters;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;

import static org.apache.flink.configuration.RestartStrategyOptions.RestartStrategyType.NO_RESTART_STRATEGY;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for {@link PipelineOptions#PARALLELISM_OVERRIDES} on StreamGraph submissions.
 *
 * <p>Both tests pass while the override has no effect on a StreamGraph (before FLINK-38770) and
 * fail once the commit makes the override take effect: an override on a forward-connected vertex
 * produces a forward parallelism mismatch that fails the job under {@code FAIL}, and a {@code -1}
 * override is applied literally, which the AdaptiveScheduler rejects.
 */
@ExtendWith(ParameterizedTestExtension.class)
class ParallelismOverrideRegressionITCase {

    private static final String SOURCE_UID = "override-source";
    private static final String MAP_UID = "override-map";
    private static final JobVertexID MAP_VERTEX_ID =
            new JobVertexID(StreamingJobGraphGenerator.generateOperatorID(MAP_UID).getBytes());

    @Parameter public SchedulerType scheduler;

    private MiniCluster miniCluster;

    @Parameters(name = "scheduler={0}")
    private static Collection<SchedulerType> schedulers() {
        return Arrays.asList(SchedulerType.Default, SchedulerType.Adaptive);
    }

    @AfterEach
    void tearDown() throws Exception {
        TestStreamEnvironment.unsetAsContext();
        if (miniCluster != null) {
            miniCluster.close();
        }
    }

    @TestTemplate
    void overrideWithForwardEdgeMismatchModeFail() throws Exception {
        startCluster();
        final Configuration jobConfiguration = new Configuration();
        jobConfiguration.set(
                PipelineOptions.PARALLELISM_OVERRIDES,
                Collections.singletonMap(MAP_VERTEX_ID.toHexString(), "3"));
        jobConfiguration.set(
                PipelineOptions.FORWARD_EDGE_PARALLELISM_MISMATCH_MODE,
                ForwardEdgeParallelismMismatchMode.FAIL);

        // The override makes source(1) -> map(3) a forward parallelism mismatch; under FAIL the job
        // must run to completion only if the override is not applied.
        runSourceMapSink(jobConfiguration);
    }

    @TestTemplate
    void minusOneOverrideResetsToDefault() throws Exception {
        startCluster();
        final Configuration jobConfiguration = new Configuration();
        jobConfiguration.set(
                PipelineOptions.PARALLELISM_OVERRIDES,
                Collections.singletonMap(MAP_VERTEX_ID.toHexString(), "-1"));

        final ArchivedExecutionGraph graph = runSourceMapSink(jobConfiguration);

        assertThat(graph.getAllVertices().get(MAP_VERTEX_ID).getParallelism()).isEqualTo(1);
    }

    private ArchivedExecutionGraph runSourceMapSink(Configuration jobConfiguration)
            throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.configure(jobConfiguration);
        env.setParallelism(1);
        env.disableOperatorChaining();
        env.fromSequence(0, 999)
                .setParallelism(1)
                .uid(SOURCE_UID)
                .name("source")
                .map(v -> v + 1)
                .uid(MAP_UID)
                .name("map")
                .sinkTo(new DiscardingSink<>());
        final JobClient jobClient = env.executeAsync();
        jobClient.getJobExecutionResult().get();
        return miniCluster.getArchivedExecutionGraph(jobClient.getJobID()).get();
    }

    private void startCluster() throws Exception {
        final Configuration configuration = new Configuration();
        configuration.set(JobManagerOptions.SCHEDULER, scheduler);
        configuration.set(RestOptions.BIND_PORT, "0");
        configuration.set(
                JobManagerOptions.SCHEDULER_EXECUTING_RESOURCE_STABILIZATION_TIMEOUT,
                Duration.ZERO);
        configuration.set(
                RestartStrategyOptions.RESTART_STRATEGY, NO_RESTART_STRATEGY.getMainValue());
        miniCluster =
                new MiniCluster(
                        new MiniClusterConfiguration.Builder()
                                .setConfiguration(configuration)
                                .setNumTaskManagers(1)
                                .setNumSlotsPerTaskManager(8)
                                .build());
        miniCluster.start();
        TestStreamEnvironment.setAsContext(miniCluster, 1);
    }
}
