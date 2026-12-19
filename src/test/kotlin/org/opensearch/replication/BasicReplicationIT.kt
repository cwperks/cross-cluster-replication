/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.replication

import org.opensearch.replication.MultiClusterAnnotations.ClusterConfiguration
import org.opensearch.replication.MultiClusterAnnotations.ClusterConfigurations
import org.assertj.core.api.Assertions.assertThat
import org.opensearch.client.ResponseException
import org.opensearch.client.opensearch._types.Result
import org.opensearch.client.opensearch._types.mapping.Property
import org.opensearch.client.transport.TransportException
import org.opensearch.test.OpenSearchTestCase.assertBusy
import org.opensearch.test.rest.OpenSearchRestTestCase
import java.util.Locale
import java.util.concurrent.TimeUnit

const val LEADER = "leaderCluster"
const val FOLL = "followCluster"

@ClusterConfigurations(
    ClusterConfiguration(clusterName = LEADER),
    ClusterConfiguration(clusterName = FOLL)
)
class BasicReplicationIT : MultiClusterRestTestCase() {
    private val leader get() = getNamedCluster(LEADER).javaClient
    private val follower get() = getNamedCluster(FOLL).javaClient

    private fun startReplication(leaderIndex: String, followerIndex: String) {
        getClientForCluster(FOLL).startReplication(StartReplicationRequest("source", leaderIndex, followerIndex), waitForRestore = true)
    }

    private fun assertReplicated(index: String, id: String, source: Map<String, Any>) {
        assertBusy({
            val response = follower.get({ it.index(index).id(id) }, Map::class.java)
            assertThat(response.found()).isTrue()
            assertThat(response.source()).isEqualTo(source)
        }, 60L, TimeUnit.SECONDS)
    }

    private fun deleteAndWaitForReplication(leaderIndex: String, followerIndex: String, id: String) {
        val response = leader.delete { it.index(leaderIndex).id(id) }
        assertThat(response.result()).isEqualTo(Result.Deleted)
        assertBusy({
            assertThat(follower.get({ it.index(followerIndex).id(id) }, Map::class.java).found()).isFalse()
        }, 60L, TimeUnit.SECONDS)
    }

    fun `test empty index replication`() {
        createConnectionBetweenClusters(FOLL, LEADER)
        val leaderIndex = randomAlphaOfLength(10).lowercase(Locale.ROOT)
        val followerIndex = randomAlphaOfLength(10).lowercase(Locale.ROOT)
        // Create an empty index on the leader and trigger replication on it
        assertThat(leader.indices().create { it.index(leaderIndex) }.acknowledged()).isTrue()
        startReplication(leaderIndex, followerIndex)
        val source = mapOf("name" to randomAlphaOfLength(20), "age" to randomInt().toString())
        fun indexDocument(id: String) {
            val response = leader.index<Map<String, String>> { it.index(leaderIndex).id(id).document(source) }
            assertThat(response.result()).isEqualTo(Result.Created)
        }
        indexDocument("1")
        assertReplicated(followerIndex, "1", source)
        // Ensure force merge on leader doesn't impact replication
        for (i in 2..5) indexDocument("$i")
        leader.indices().forcemerge { it.index(leaderIndex) }
        for (i in 6..10) indexDocument("$i")
        assertBusy({
            for (i in 2..10) {
                val getResponse = follower.get({ it.index(followerIndex).id("$i") }, Map::class.java)
                assertThat(getResponse.found()).isTrue()
                assertThat(getResponse.source()).isEqualTo(source)
            }
        }, 60L, TimeUnit.SECONDS)
        // Force merge on follower however isn't allowed due to WRITE block
        val exception = expectThrows(TransportException::class.java) {
            follower.indices().forcemerge { it.index(followerIndex) }
        }
        // RestClientTransport wraps HTTP 403 responses before decoding the OpenSearch error.
        val response = (exception.cause as ResponseException).response
        assertThat(response.statusLine.statusCode).isEqualTo(403)
        val error = OpenSearchRestTestCase.entityAsMap(response)["error"] as Map<*, *>
        assertThat(error["type"]).isEqualTo("cluster_block_exception")
        assertThat(error["reason"]).isEqualTo(
            "index [$followerIndex] blocked by: [FORBIDDEN/1000/index read-only(cross-cluster-replication)];"
        )
    }

    fun `test knn index replication`() {
        assumeTrue("Requires the k-NN plugin", java.lang.Boolean.getBoolean("tests.knn_plugin_enabled"))
        createConnectionBetweenClusters(FOLL, LEADER)
        val leaderIndexName = randomAlphaOfLength(10).lowercase(Locale.ROOT)
        val followerIndexName = randomAlphaOfLength(10).lowercase(Locale.ROOT)
        fun vector(dimension: Int) = Property.of { it.knnVector { v -> v.dimension(dimension) } }
        val createIndexResponse = leader.indices().create { request ->
            request.index(leaderIndexName)
                .settings { it.knn(true) }
                .mappings { it.properties("my_vector1", vector(2)).properties("my_vector2", vector(4)) }
        }
        assertThat(createIndexResponse.acknowledged()).isTrue()
        startReplication(leaderIndexName, followerIndexName)

        fun indexVector(id: String, source: Map<String, Any>, expected: Result) {
            val response = leader.index<Map<String, Any>> { it.index(leaderIndexName).id(id).document(source) }
            assertThat(response.result()).isEqualTo(expected)
            assertReplicated(followerIndexName, id, source)
        }
        indexVector("1", mapOf("my_vector1" to listOf(2.5, 3.5), "price" to 7.1), Result.Created)
        indexVector("1", mapOf("my_vector1" to listOf(3.5, 4.5), "price" to 12.9), Result.Updated)
        val update = leader.indices().putMapping { it.index(leaderIndexName).properties("my_vector3", vector(4)) }
        assertThat(update.acknowledged()).isTrue()
        indexVector("2", mapOf("my_vector3" to listOf(3.1, 4.5, 5.7, 8.9), "price" to 17.9), Result.Created)
        deleteAndWaitForReplication(leaderIndexName, followerIndexName, "1")
    }

    fun `test existing index replication`() {
        createConnectionBetweenClusters(FOLL, LEADER)
        // Create an index with data before commencing replication
        val leaderIndex = randomAlphaOfLength(10).lowercase(Locale.ROOT)
        val followerIndex = randomAlphaOfLength(10).lowercase(Locale.ROOT)
        val source = mapOf("name" to randomAlphaOfLength(20), "age" to randomInt().toString())
        val response = leader.index<Map<String, String>> { it.index(leaderIndex).id("1").document(source) }
        assertThat(response.result()).isEqualTo(Result.Created)
        startReplication(leaderIndex, followerIndex)
        assertReplicated(followerIndex, "1", source)
    }

    fun `test that index operations are replayed to follower during replication`() {
        createConnectionBetweenClusters(FOLL, LEADER)
        val leaderIndexName = randomAlphaOfLength(10).lowercase(Locale.ROOT)
        val followerIndexName = randomAlphaOfLength(10).lowercase(Locale.ROOT)
        assertThat(leader.indices().create { it.index(leaderIndexName) }.acknowledged()).isTrue()
        startReplication(leaderIndexName, followerIndexName)
        for (expected in listOf(Result.Created, Result.Updated)) {
            val source = mapOf("name" to randomAlphaOfLength(20), "age" to randomInt().toString())
            val response = leader.index<Map<String, String>> { it.index(leaderIndexName).id("1").document(source) }
            assertThat(response.result()).isEqualTo(expected)
            assertReplicated(followerIndexName, "1", source)
        }
        deleteAndWaitForReplication(leaderIndexName, followerIndexName, "1")
    }
}
