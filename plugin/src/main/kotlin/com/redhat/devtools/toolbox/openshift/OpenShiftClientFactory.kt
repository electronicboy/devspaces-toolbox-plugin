package com.redhat.devtools.toolbox.openshift

import com.jetbrains.toolbox.api.core.diagnostics.Logger
import io.fabric8.kubernetes.client.Config
import io.fabric8.kubernetes.client.KubernetesClientBuilder
import io.fabric8.kubernetes.client.internal.KubeConfigUtils
import io.fabric8.openshift.client.OpenShiftClient
import java.io.File

/**
 * Builds OpenShift clients targeting a user-selected kube context.
 *
 * Instead of always relying on the system-configured current context (which is
 * unstable - it changes whenever the user runs `oc login` / `kubectl config
 * use-context`), the plugin lets the user pin a context in the settings UI.
 * [contextProvider] supplies the currently selected context name; it is read on
 * every [create] call so a change in the settings takes effect immediately.
 *
 * A `null`/blank context falls back to the kubeconfig's current context,
 * preserving the previous behaviour.
 */
class OpenShiftClientFactory(
    private val logger: Logger,
    private val contextProvider: () -> String? = { null }
) {

    fun create(): OpenShiftClient {
        return try {
            val context = contextProvider()?.ifBlank { null }
            logger.debug("Building OpenShift client for context: ${context ?: "<system current context>"}")
            // autoConfigure(null) keeps the kubeconfig's current-context selection.
            val config = Config.autoConfigure(context)
            KubernetesClientBuilder().withConfig(config).build().adapt(OpenShiftClient::class.java)
        } catch (e: Exception) {
            logger.debug("Failed to build OpenShift client: ${e.message}")
            throw e
        }
    }

    /**
     * A context available in the user's kubeconfig(s).
     */
    data class KubeContext(
        val name: String,
        val cluster: String?,
        val namespace: String?,
        val user: String?
    )

    /**
     * Lists every context found across the configured kubeconfig files.
     *
     * Returns an empty list (never throws) when no kubeconfig is reachable, so
     * the settings UI can render gracefully on a machine without `oc`/`kubectl`
     * configured.
     */
    fun listContexts(): List<KubeContext> {
        return kubeconfigFiles().flatMap { file ->
            try {
                KubeConfigUtils.parseConfig(file).contexts.orEmpty().mapNotNull { named ->
                    val name = named.name ?: return@mapNotNull null
                    KubeContext(
                        name = name,
                        cluster = named.context?.cluster,
                        namespace = named.context?.namespace,
                        user = named.context?.user
                    )
                }
            } catch (e: Exception) {
                logger.warn("Could not parse kubeconfig ${file.path}: ${e.message}")
                emptyList()
            }
        }
            // Multiple kubeconfig files may declare the same context name; keep the first.
            .distinctBy { it.name }
            .sortedBy { it.name }
    }

    /**
     * The current-context declared by the kubeconfig (the value used when no
     * explicit context is pinned), or null if none is set.
     */
    fun currentContextName(): String? {
        return kubeconfigFiles().firstNotNullOfOrNull { file ->
            try {
                KubeConfigUtils.parseConfig(file).currentContext?.ifBlank { null }
            } catch (e: Exception) {
                null
            }
        }
    }

    private fun kubeconfigFiles(): List<File> {
        return try {
            Config.getKubeconfigFilenames()
                .map(::File)
                .filter { it.isFile }
        } catch (e: Exception) {
            logger.warn("Could not resolve kubeconfig files: ${e.message}")
            emptyList()
        }
    }
}
