/*
 * Copyright (c) 2026 Red Hat, Inc.
 * This program and the accompanying materials are made
 * available under the terms of the Eclipse Public License 2.0
 * which is available at https://www.eclipse.org/legal/epl-2.0/
 *
 * SPDX-License-Identifier: EPL-2.0
 *
 * Contributors:
 *   Red Hat, Inc. - initial API and implementation
 */
package com.redhat.devtools.toolbox.environment

import com.jetbrains.toolbox.api.core.diagnostics.Logger
import com.jetbrains.toolbox.api.localization.LocalizableStringFactory
import com.jetbrains.toolbox.api.remoteDev.AfterDisconnectHook
import com.jetbrains.toolbox.api.remoteDev.BeforeConnectionHook
import com.jetbrains.toolbox.api.remoteDev.EnvironmentVisibilityState
import com.jetbrains.toolbox.api.remoteDev.RemoteProviderEnvironment
import com.jetbrains.toolbox.api.remoteDev.environments.EnvironmentContentsView
import com.jetbrains.toolbox.api.remoteDev.states.EnvironmentDescription
import com.jetbrains.toolbox.api.remoteDev.states.RemoteEnvironmentState
import com.jetbrains.toolbox.api.remoteDev.states.StandardRemoteEnvironmentState
import com.redhat.devtools.toolbox.openshift.DevWorkspace
import com.redhat.devtools.toolbox.openshift.DevWorkspaces
import com.redhat.devtools.toolbox.openshift.OpenShiftClientFactory
import io.fabric8.kubernetes.client.LocalPortForward
import io.fabric8.openshift.client.OpenShiftClient
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.update

/**
 * Reactive wrapper around [EnvironmentConfig] that satisfies the Toolbox API.
 */
class DevSpacesRemoteEnvironment(
    private val initialConfig: EnvironmentConfig,
    private val contentsViewFactory: EnvironmentContentsViewFactory = SshEnvironmentContentsViewFactory(),
    private val localizableStringFactory: LocalizableStringFactory,
    private val logger: Logger,
    private val clientFactory: OpenShiftClientFactory
) : RemoteProviderEnvironment(initialConfig.id), BeforeConnectionHook, AfterDisconnectHook {

    // Mutable internal state
    private var _currentConfig: EnvironmentConfig = initialConfig
    private val _state = MutableStateFlow(stateForPhase(initialConfig.tags["phase"]))
    private val _description = MutableStateFlow<EnvironmentDescription>(
        EnvironmentDescription.General(initialConfig.description?.let { localizableStringFactory.ptrl(it) })
    )
    private var _visible: Boolean = false

    // While a connection is being established we drive state/description with live
    // progress ("Starting workspace…", "Waiting for SSH…"). The periodic list refresh
    // must not overwrite that feedback mid-connection, so it is suppressed while true.
    @Volatile
    private var connecting = false

    private val _connectionRequest = MutableStateFlow(false)

    // Port forwarding resources (kept alive during connection)
    private var activeClient: OpenShiftClient? = null
    private var activePortForward: LocalPortForward? = null

    //  Public reactive properties (observed by Toolbox UI)
    override val secondaryInformation: String? = initialConfig.tags["owner"]

    override var nameFlow: MutableStateFlow<String> = _currentConfig.name

    override val state: MutableStateFlow<RemoteEnvironmentState> = _state

    override val description: MutableStateFlow<EnvironmentDescription> = _description

    override val connectionRequest: Flow<Boolean> = _connectionRequest

    // Hide the Toolbox-provided `Delete` action in the `Environment actions` menu.
    // We don't need that for now.
    override val deleteActionFlow: StateFlow<(() -> Unit)?> = MutableStateFlow(null)

    override suspend fun getContentsView(): EnvironmentContentsView {
        logger.debug("PLUGIN: getContentsView called for id='${initialConfig.id}', name='${_currentConfig.name}'")
        val view = contentsViewFactory.create(
            _currentConfig,
            portProvider = { PortAllocator.get(initialConfig.id) ?: 0 },
            credentialsProvider = { SshCredentialsStore.get(initialConfig.id) }
        )
        logger.debug("PLUGIN: Created view with ${_currentConfig.availableIdeProductCodes.size} IDEs, ${_currentConfig.projectPaths.size} projects")
        return view
    }

    override fun setVisible(visibilityState: EnvironmentVisibilityState) {
        _visible = visibilityState.statusVisible
    }

    // Update methods (called by Repository)
    fun updateState(newState: RemoteEnvironmentState, errorMessage: String? = null) {
        _state.update { newState }
        if (errorMessage != null) {
            _description.update { EnvironmentDescription.General(localizableStringFactory.ptrl(errorMessage)) }
        }
    }

    fun updateConnectionRequest(newState: Boolean, errorMessage: String? = null) {
        _connectionRequest.update { newState }
        if (errorMessage != null) {
            _description.update { EnvironmentDescription.General(localizableStringFactory.ptrl(errorMessage)) }
        }
    }

    fun updateConfig(newConfig: EnvironmentConfig) {
        require(newConfig.id == initialConfig.id) { logger.info("Cannot change environment ID for ${initialConfig.id}") }
        _currentConfig = newConfig
        // Don't stomp on the live connection progress with a periodic phase refresh.
        if (connecting) return
        _state.update { stateForPhase(newConfig.tags["phase"]) }
        _description.update {
            EnvironmentDescription.General(newConfig.description?.let { localizableStringFactory.ptrl(it) })
        }
    }

    /** Surfaces a step of the connection flow as the environment's live status. */
    private fun progress(message: String) {
        logger.info("Connection progress for ${initialConfig.id}: $message")
        _state.update { StandardRemoteEnvironmentState.Activating }
        _description.update { EnvironmentDescription.General(localizableStringFactory.ptrl(message)) }
    }

    /**
     * True if [t] (or anything in its cause chain) looks like a transient connectivity/timeout
     * failure — the kind that a brief flaky-network or slow-API window produces and that a retry
     * a moment later usually rides through. Deliberately conservative: a genuine error (NotFound,
     * auth, etc.) is not matched, so it fails fast instead of retrying pointlessly.
     */
    private fun isTransient(t: Throwable?): Boolean {
        var e = t
        while (e != null) {
            if (e is java.util.concurrent.TimeoutException ||
                e is java.net.SocketTimeoutException ||
                e is java.net.ConnectException
            ) return true
            val m = e.message?.lowercase() ?: ""
            if ("timeout" in m || "timed out" in m || "unable to connect" in m ||
                "connection refused" in m || "connection reset" in m
            ) return true
            e = e.cause
        }
        return false
    }

    /**
     * Runs [op], retrying a few times with linear backoff when it fails transiently (see
     * [isTransient]). The cluster API here is intermittently slow/unreachable, and fabric8's
     * default per-call timeout is only ~10s, so a single blip would otherwise abort the whole
     * connection. Non-transient failures propagate immediately.
     */
    private fun <T> withRetry(what: String, attempts: Int = 3, baseDelayMs: Long = 750, op: () -> T): T {
        var lastError: Exception? = null
        for (attempt in 1..attempts) {
            try {
                return op()
            } catch (e: Exception) {
                lastError = e
                if (!isTransient(e) || attempt == attempts) throw e
                logger.warn("$what failed (attempt $attempt/$attempts), retrying: ${e.message}")
                progress("$what — retrying (cluster API slow to respond)…")
                Thread.sleep(baseDelayMs * attempt)
            }
        }
        throw lastError!! // unreachable: the loop either returns or throws
    }

    fun getConfig(): EnvironmentConfig = _currentConfig

    override fun getBeforeConnectionHooks(): List<BeforeConnectionHook> = listOf(this)

    override fun getAfterDisconnectHooks(): List<AfterDisconnectHook> = listOf(this)

    /**
     * Hook that runs on each attempt to establish an SSH connection to the remote environment.
     *
     * Its goals are:
     * - start a workspace if needed
     * - forward a remote SSH port to a random local one, which is used by Toolbox
     * - fetch the SSH credentials from the workspace to pass to Toolbox
     */
    override fun beforeConnection() {
        logger.info("Running before connection hook for environment: ${initialConfig.id}")

        // Drive the UI with live progress for the duration of the connection, and stop the
        // periodic list refresh from overwriting it (see updateConfig). Cleared in `finally`.
        connecting = true
        try {
            progress("Connecting…")

            // A previous connection attempt may have left a port forward bound (e.g. the hook
            // succeeded but a later step in the connection failed and Toolbox retried this hook
            // without calling afterDisconnect first). Release it before binding the same local
            // port again, otherwise the retry fails with "Address already in use".
            closePortForward()

            val namespace = _currentConfig.tags["namespace"]
                ?: throw IllegalStateException("Namespace not found in environment config")
            val workspaceName = _currentConfig.name.value

            val client = clientFactory.create()
            activeClient = client

            // Ensure workspace is up and running before establishing port forward
            val devWorkspaces = DevWorkspaces(client, logger)
            val workspace = withRetry("Fetching workspace") { devWorkspaces.get(namespace, workspaceName) }

            if (!workspace.running) {
                logger.info("Workspace $workspaceName is not running (phase: ${workspace.phase}). Starting...")
                progress("Starting workspace \"$workspaceName\" — this can take a few minutes…")

                val started = runBlocking {
                    devWorkspaces.startAndWait(namespace, workspaceName, timeoutSeconds = 300)
                }

                if (!started) {
                    throw IllegalStateException("Workspace $workspaceName failed to start within timeout")
                }

                logger.info("Workspace $workspaceName is now running")
            }

            // Establish port forwarding
            progress("Establishing SSH tunnel to the workspace…")
            val pod = withRetry("Finding workspace pod") {
                client.pods()
                    .inNamespace(namespace)
                    .withLabel("controller.devfile.io/devworkspace_name", workspaceName)
                    .list()
                    .items
                    .firstOrNull()
            } ?: throw IllegalStateException("No pod found for workspace $workspaceName in namespace $namespace")

            logger.info("Found pod: ${pod.metadata.name} for workspace: $workspaceName")

            val savedPort = PortAllocator.get(initialConfig.id)
            activePortForward = client.pods()
                .inNamespace(namespace)
                .withName(pod.metadata.name)
                .portForward(_currentConfig.port, savedPort ?: 0)

            if (savedPort == null) {
                PortAllocator.save(initialConfig.id, activePortForward!!.localPort)
            }

            val localPort = activePortForward!!.localPort
            logger.info("Port forward established: localhost:$localPort -> pod:${_currentConfig.port}")

            // The local socket above is ready as soon as portForward() returns, but the relay to the
            // pod is wired up asynchronously and isn't guaranteed to be live yet. Connecting through it
            // too early (e.g. the SSH client right after this hook returns) can get an immediate
            // "Connection refused" even though the target sshd has been up for a while. Confirm the
            // tunnel actually accepts a connection before handing the port to Toolbox.
            progress("Waiting for the workspace SSH server…")
            try {
                waitForPortForwardReady(localPort)
            } catch (e: IllegalStateException) {
                closePortForward()
                throw e
            }

            // Read SSH credentials from container if not cached
            if (SshCredentialsStore.get(initialConfig.id) == null) {
                progress("Fetching SSH credentials…")
                val sshKey = withRetry("Fetching SSH key") {
                    fetchSshKeyFromContainer(client, namespace, pod.metadata.name)
                }
                val username = withRetry("Fetching SSH username") {
                    readFileInContainer(client, namespace, pod.metadata.name, "/sshd/username")
                }.trim()

                if (sshKey.isNotBlank() && username.isNotBlank()) {
                    SshCredentialsStore.save(initialConfig.id, SshCredentialsStore.Credentials(sshKey, username))
                    logger.info("SSH credentials fetched from container for workspace: $workspaceName")
                } else {
                    logger.error("Failed to fetch SSH credentials from container for workspace: $workspaceName")
                }
            }

            // The plugin's work is done. Toolbox now deploys its agent and starts the IDE
            // backend over the tunnel — steps the plugin cannot observe — so reflect the
            // workspace as running rather than freezing on a progress message that would
            // otherwise stick (the periodic list refresh may not fire if the config is
            // unchanged). If the IDE backend itself fails to come up, that surfaces in
            // Toolbox's own connection UI, not here.
            _state.update { StandardRemoteEnvironmentState.Active }
            _description.update {
                EnvironmentDescription.General(localizableStringFactory.ptrl(DevWorkspace.PHASE_RUNNING))
            }
        } catch (e: Exception) {
            // Surface the failure in the status; the thrown message is also shown by Toolbox.
            // The next list refresh reconciles the state back to the workspace's real phase.
            _state.update { StandardRemoteEnvironmentState.FailedToStart }
            // Never leave a half-open port forward behind — it would make the next attempt trip
            // over "Address already in use" or connect through a dead tunnel.
            closePortForward()
            // Replace fabric8's raw timeout stack trace with something actionable when the cluster
            // API was briefly unreachable (flaky network/VPN). Toolbox shows this message in the UI.
            if (isTransient(e)) {
                throw IllegalStateException(
                    "Couldn't reach the workspace's cluster API — it timed out (flaky network or VPN, " +
                        "or the API was briefly unavailable). Please try connecting again.",
                    e
                )
            }
            throw e
        } finally {
            connecting = false
        }
    }

    /**
     * Blocks until the local port-forward is actually relaying traffic to a live sshd, or throws
     * once [timeoutMs] has elapsed. A bare TCP connect isn't a strong enough signal: fabric8's
     * local listening socket accepts connections immediately regardless of whether the tunnel to
     * the pod is wired up yet, so a successful connect() can still be followed by the remote side
     * refusing the actual proxied connection. Reading the SSH identification banner that a real
     * sshd sends immediately on connect (RFC 4253 4.2) proves the whole path is live end-to-end.
     */
    private fun waitForPortForwardReady(port: Int, timeoutMs: Long = 5000, retryDelayMs: Long = 200) {
        val deadline = System.currentTimeMillis() + timeoutMs
        var lastError: java.io.IOException? = null
        // Track whether we ever got a TCP connection through the tunnel. This lets us tell apart
        // "the port forward never came up" from "the tunnel is fine but the remote sshd won't talk",
        // which are very different problems to chase (local/networking vs. the workspace pod itself).
        var everConnected = false
        while (System.currentTimeMillis() < deadline) {
            try {
                java.net.Socket().use { socket ->
                    socket.connect(java.net.InetSocketAddress("localhost", port), 500)
                    everConnected = true
                    socket.soTimeout = 1000
                    if (socket.getInputStream().read() == -1) {
                        throw java.io.IOException("remote closed the connection before sending an SSH identification banner")
                    }
                }
                return
            } catch (e: java.io.IOException) {
                lastError = e
                Thread.sleep(retryDelayMs)
            }
        }
        val message = if (everConnected) {
            "The SSH server in the workspace did not send an identification banner on localhost:$port " +
                "within ${timeoutMs}ms. The port forward is working, but sshd inside the workspace pod is " +
                "dropping connections before authentication — it may be misconfigured or still starting up."
        } else {
            "The port forward on localhost:$port did not accept a connection within ${timeoutMs}ms; " +
                "the tunnel to the workspace pod may not be established yet."
        }
        throw IllegalStateException(message, lastError)
    }

    private fun fetchSshKeyFromContainer(
        client: OpenShiftClient,
        namespace: String,
        podName: String
    ): String {
        // Try the DevWorkspace operator's pre-configured key first. This must be the PRIVATE
        // key (/etc/ssh/dwo_ssh_key) — Toolbox authenticates with it, and its public half is
        // what the operator places in the workspace's authorized_keys. Reading the ".pub" here
        // hands Toolbox a public key: sshd accepts the key offer but the client can't produce a
        // signature, so auth falls through to a password prompt (which the account doesn't have).
        val preConfiguredKey = readFileInContainer(client, namespace, podName, "/etc/ssh/dwo_ssh_key")
        if (preConfiguredKey.isNotBlank()) {
            logger.info("Using pre-configured SSH key")
            return preConfiguredKey
        }

        // Fall back to generated key
        val generatedKey = readFileInContainer(client, namespace, podName, "/sshd/ssh_client_key")
        if (generatedKey.isNotBlank()) {
            logger.info("Using generated SSH key")
            return generatedKey
        }

        // In early versions (<3.28), of Dev Spaces ssd component the generated key has different location.
        // To support backward compatibility, check it as well.
        val generatedKeyAlt = readFileInContainer(client, namespace, podName, "/sshd/ssh_client_ed25519_key")
        if (generatedKeyAlt.isNotBlank()) {
            logger.info("Using generated SSH key")
            return generatedKeyAlt
        }

        return ""
    }

    private fun readFileInContainer(
        client: OpenShiftClient,
        namespace: String,
        podName: String,
        filePath: String
    ): String {
        val output = java.io.ByteArrayOutputStream()
        val latch = java.util.concurrent.CountDownLatch(1)
        client.pods()
            .inNamespace(namespace)
            .withName(podName)
            .inContainer("jetbrains-sshd-page")
            .writingOutput(output)
            .usingListener(object : io.fabric8.kubernetes.client.dsl.ExecListener {
                override fun onClose(code: Int, reason: String?) { latch.countDown() }
                override fun onFailure(t: Throwable?, response: io.fabric8.kubernetes.client.dsl.ExecListener.Response?) { latch.countDown() }
            })
            .exec("cat", filePath)
        latch.await(10, java.util.concurrent.TimeUnit.SECONDS)
        return output.toString(Charsets.UTF_8)
    }

    override fun afterDisconnect(isManual: Boolean) {
        logger.info("Running after disconnect hook for environment: ${initialConfig.id}")
        connecting = false
        updateConnectionRequest(false)
        closePortForward()
    }

    fun closePortForward() {
        try {
            activePortForward?.close()
            activePortForward = null
            logger.info("Port forward closed")
        } catch (e: Exception) {
            logger.debug("Error closing port forward: ${e.message}")
        }

        try {
            activeClient?.close()
            activeClient = null
        } catch (e: Exception) {
            logger.debug("Error closing client: ${e.message}")
        }
    }

    companion object {
        /**
         * Maps a DevWorkspace phase to the Toolbox status shown in the environments list,
         * so a stopped/starting/failed workspace no longer misleadingly reads as "Active".
         * Stopped maps to Hibernated (Toolbox still offers connect, which resumes it via
         * [beforeConnection]); an unknown/empty phase falls back to Inactive.
         */
        private fun stateForPhase(phase: String?): RemoteEnvironmentState = when (phase) {
            DevWorkspace.PHASE_RUNNING -> StandardRemoteEnvironmentState.Active
            DevWorkspace.PHASE_STARTING -> StandardRemoteEnvironmentState.Activating
            DevWorkspace.PHASE_STOPPING -> StandardRemoteEnvironmentState.Hibernating
            DevWorkspace.PHASE_STOPPED -> StandardRemoteEnvironmentState.Hibernated
            DevWorkspace.PHASE_FAILED -> StandardRemoteEnvironmentState.Failed
            else -> StandardRemoteEnvironmentState.Inactive
        }
    }
}

/**
 * Extension function to create RemoteEnvironment from config.
 */
fun EnvironmentConfig.toRemoteEnvironment(
    factory: EnvironmentContentsViewFactory = SshEnvironmentContentsViewFactory(),
    localizableStringFactory: LocalizableStringFactory,
    logger: Logger,
    clientFactory: OpenShiftClientFactory
): DevSpacesRemoteEnvironment {
    return DevSpacesRemoteEnvironment(this, factory, localizableStringFactory, logger, clientFactory)
}
