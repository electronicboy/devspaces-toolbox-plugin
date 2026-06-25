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
package com.redhat.devtools.toolbox

import com.jetbrains.toolbox.api.core.diagnostics.Logger
import com.jetbrains.toolbox.api.localization.LocalizableStringFactory
import com.jetbrains.toolbox.api.ui.components.ComboBoxField
import com.jetbrains.toolbox.api.ui.components.LabelField
import com.jetbrains.toolbox.api.ui.components.LabelStyleType
import com.jetbrains.toolbox.api.ui.components.UiField
import com.jetbrains.toolbox.api.ui.components.UiPage
import com.redhat.devtools.toolbox.openshift.OpenShiftClientFactory
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach

/**
 * Settings page that lets the user pick which kube context the plugin uses to
 * talk to the cluster, rather than relying on the (unstable) system-configured
 * current context.
 *
 * The selection is applied instantly: changing the dropdown persists the choice
 * and invokes [onContextChanged] so the environment list reloads against the
 * newly selected cluster.
 */
class ContextSettingsPage(
    private val clientFactory: OpenShiftClientFactory,
    private val settings: DevSpacesSettings,
    private val localizableStringFactory: LocalizableStringFactory,
    private val coroutineScope: CoroutineScope,
    private val logger: Logger,
    private val onContextChanged: () -> Unit
) : UiPage(localizableStringFactory.pnotr("OpenShift cluster context")) {

    // Sentinel for "use whatever the kubeconfig current-context points at".
    private val systemDefaultValue = ""

    private val _fields = MutableStateFlow<List<UiField>>(emptyList())
    override val fields: StateFlow<List<UiField>> = _fields

    // Collects the dropdown selection; tied to the page's visible lifetime so it
    // is not duplicated or leaked across show/hide cycles.
    private var selectionJob: Job? = null

    override fun beforeShow() {
        selectionJob?.cancel()
        _fields.value = buildFields()
    }

    override fun afterHide() {
        selectionJob?.cancel()
        selectionJob = null
    }

    private fun buildFields(): List<UiField> {
        val contexts = clientFactory.listContexts()
        val currentContext = clientFactory.currentContextName()

        val systemLabel = currentContext
            ?.let { "System current context ($it)" }
            ?: "System current context"

        val values = buildList {
            add(ComboBoxField.LabelledValue(localizableStringFactory.pnotr(systemLabel), systemDefaultValue))
            contexts.forEach { ctx ->
                val suffix = ctx.namespace?.let { " — $it" } ?: ""
                add(ComboBoxField.LabelledValue(localizableStringFactory.pnotr("${ctx.name}$suffix"), ctx.name))
            }
        }

        // Reflect the persisted choice; fall back to the system-default entry.
        val selected = settings.openShiftContext?.takeIf { saved -> values.any { it.value == saved } }
            ?: systemDefaultValue

        val combo = ComboBoxField<String>(
            ComboBoxField.Label(localizableStringFactory.pnotr("Context")),
            selected,
            values,
            ComboBoxField.FilterOptions("Search contexts")
        )

        // Apply instantly: persist + refresh whenever the user changes the selection.
        // drop(1) skips the initial value so merely opening the page is a no-op.
        selectionJob = combo.selectedValueState
            .drop(1)
            .onEach { value -> applyContext(value) }
            .launchIn(coroutineScope)

        val description = LabelField(
            localizableStringFactory.pnotr(
                if (contexts.isEmpty()) {
                    "No kube contexts were found. Make sure you are logged in " +
                        "(e.g. via 'oc login ...') so a kubeconfig is available."
                } else {
                    "Select the context used to connect to OpenShift Dev Spaces. " +
                        "Changing it reloads the workspace list immediately."
                }
            ),
            LabelStyleType.Normal
        )

        return listOf(description, combo)
    }

    private fun applyContext(value: String?) {
        val newContext = value?.ifBlank { null }
        if (settings.openShiftContext == newContext) return

        logger.info("OpenShift context changed to: ${newContext ?: "<system current context>"}")
        settings.openShiftContext = newContext
        onContextChanged()
    }
}
