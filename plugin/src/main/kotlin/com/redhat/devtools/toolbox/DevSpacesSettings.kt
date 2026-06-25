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

import com.jetbrains.toolbox.api.core.PluginSettingsStore

/**
 * Typed accessor over the Toolbox-provided [PluginSettingsStore] (a persisted
 * `Map<String, String>`), used to remember user preferences across restarts.
 */
class DevSpacesSettings(private val store: PluginSettingsStore) {

    /**
     * The kube context the user pinned for talking to the cluster.
     *
     * `null` means "use the kubeconfig's current context" - the default,
     * system-configured behaviour. Setting it to null/blank clears the pin.
     */
    var openShiftContext: String?
        get() = store[OPENSHIFT_CONTEXT_KEY]?.ifBlank { null }
        set(value) {
            if (value.isNullOrBlank()) {
                store.remove(OPENSHIFT_CONTEXT_KEY)
            } else {
                store[OPENSHIFT_CONTEXT_KEY] = value
            }
        }

    companion object {
        private const val OPENSHIFT_CONTEXT_KEY = "openshift.context"
    }
}
