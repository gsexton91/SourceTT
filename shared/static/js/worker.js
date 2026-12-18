import {
	normalizeConfig,
	clearSelections,
	getConfigValidationErrors,
	createDirtyStateUpdater,
	createDefaultPLC,
	createDefaultAgent,
	exportConfigJsonFile,
	importConfigFromFile,
	removeDuplicateTagsAndMappings,
	triggerFileDownload,
} from "./utils.js";
import {
	useNotifications,
	SEVERITY_LABELS,
	formatNotificationTime,
	getBadgeClass,
} from "./notifications.js";

const { ref, shallowRef, computed, onMounted, watch } = Vue;

export default function workerSetup() {
	const appMode = ref("worker");
	const config = ref({ plcs: [], agents: [] });
	const configBaseline = ref("");
	const managedMode = ref(window.__MANAGED_MODE__ === true);
	const workerName = ref(window.__WORKER_NAME__ || "Standalone Worker");
	const workerNameDraft = ref(workerName.value || "");
	const selectedType = ref("");
	const selectedIdx = ref(0);
	const renameEditing = ref(false);
	const isSaving = ref(false);

	const isDirty = ref(false);

	// UI state
	const isGlobalMenuOpen = ref(false);
	const workerId = ref("");

	// Auth state for standalone mode
	const authEnabled = ref(false);
	const isLoggedIn = ref(false);
	const authToken = ref(localStorage.getItem("workerAuthToken") || "");
	const currentUser = ref(null);
	const loginError = ref("");
	const loginUsername = ref("");
	const loginPassword = ref("");
	const selfNewUsername = ref("");
	const selfNewPassword = ref("");
	const authUsers = ref([]);
	const superadminPasswordDrafts = ref({});
	const superadminUsernameDrafts = ref({});
	const createUserUsername = ref("");
	const createUserPassword = ref("");
	const createUserRole = ref("viewer");

	async function fetchWithAuth(url, options = {}) {
		const headers = { ...(options.headers || {}) };
		if (authToken.value) headers.Authorization = `Bearer ${authToken.value}`;
		const res = await fetch(url, {
			...options,
			headers,
		});
		if (res.status === 401 && !url.startsWith("/api/auth/")) {
			await checkAuthStatus();
		}
		return res;
	}

	const configValidationErrors = computed(() =>
		getConfigValidationErrors(config.value),
	);
	const validateConfig = () => {
		// This is intentionally left mostly unimplemented as the backend will perform full validation and return errors on save.
		// The computed property above will catch some basic topic format issues to prevent really bad configs from being saved.
	};

	const updateDirtyState = createDirtyStateUpdater({
		getCurrentConfig: () => config.value,
		getBaseline: () => configBaseline.value,
		setDirty: (next) => {
			isDirty.value =
				next ||
				backupConfigDirty.value ||
				pendingBackupDeletes.value.length > 0;
		},
	});

	const availableLogs = ref([]);
	const availableBackups = ref([]);
	const backupConfig = ref({
		daily: false,
		weekly: false,
		monthly: false,
		keepCount: 10,
	});
	const backupBusy = ref(false);
	const pendingBackupDeletes = ref([]);
	const backupConfigDirty = ref(false);

	const filterPendingBackupDeletes = (files) => {
		if (!Array.isArray(files)) return [];
		if (pendingBackupDeletes.value.length === 0) return files;
		return files.filter((f) => !pendingBackupDeletes.value.includes(f));
	};

	const liveStatus = ref({});
	const queueSizeMB = ref(0);
	const maxQueueMB = ref(100);
	const badTagsPLCs = ref({}); // PLC name -> bad tag count (from actual status, not notifications)

	// Computed stats
	const totalEnabledTags = computed(() => {
		let count = 0;
		for (const plc of config.value.plcs || []) {
			if (plc.enabled && plc.tags) {
				count += plc.tags.filter((t) => t.enabled !== false).length;
			}
		}
		return count;
	});

	const totalMappings = computed(() => {
		let count = 0;
		for (const agent of config.value.agents || []) {
			if (agent.enabled && agent.mappings) {
				count += agent.mappings.filter((m) => m.enabled !== false).length;
			}
		}
		return count;
	});

	// Note: activeAlerts, activeTodos, totalNotifications are defined after authHeaders below

	const activePLC = computed(() => {
		if (selectedType.value === "plc" && config.value.plcs)
			return config.value.plcs[selectedIdx.value] || null;
		return null;
	});

	const activeAgent = computed(() => {
		if (selectedType.value === "agent" && config.value.agents)
			return config.value.agents[selectedIdx.value] || null;
		return null;
	});

	const editorTitle = computed(() => {
		if (selectedType.value === "plc" && activePLC.value)
			return "PLC: " + (activePLC.value.name || "Unnamed");
		if (selectedType.value === "agent" && activeAgent.value)
			return "Agent: " + (activeAgent.value.name || "Unnamed");
		return "Worker Overview";
	});

	const fetchConfig = async () => {
		try {
			const res = await fetchWithAuth("/api/config");
			if (res.ok) {
				const data = await res.json();
				config.value = normalizeConfig(data);
				configBaseline.value = JSON.stringify(config.value);
				validateConfig();
			}
		} catch (e) {
			console.error("Failed to load config");
		}
	};

	const fetchWorkerName = async () => {
		try {
			const res = await fetchWithAuth("/api/worker/name");
			if (res.ok) {
				const data = await res.json();
				const name = (data.workerName || "").trim();
				if (name) {
					workerName.value = name;
					workerNameDraft.value = name;
				}
			}
		} catch (e) {}
	};

	const saveWorkerName = async () => {
		const trimmed = (workerNameDraft.value || "").trim();
		if (!trimmed) {
			alert("Worker name cannot be empty.");
			return;
		}
		try {
			const res = await fetchWithAuth("/api/worker/name", {
				method: "POST",
				headers: { "Content-Type": "application/json" },
				body: JSON.stringify({ workerName: trimmed }),
			});
			if (res.ok) {
				const data = await res.json();
				workerName.value = (data.workerName || trimmed).trim();
				workerNameDraft.value = workerName.value;
				renameEditing.value = false;
			} else {
				alert("Failed to save worker name: " + (await res.text()));
			}
		} catch (e) {
			alert("Network error while saving worker name");
		}
	};

	const saveConfig = async () => {
		if (managedMode.value) return;
		if (!canEdit.value) return;
		if (configValidationErrors.value.length > 0) {
			alert(
				"Cannot Save Configuration:\n\n• " +
					configValidationErrors.value.join("\n• "),
			);
			return;
		}

		isSaving.value = true;
		try {
			const res = await fetchWithAuth("/api/config", {
				method: "POST",
				headers: { "Content-Type": "application/json" },
				body: JSON.stringify(config.value),
			});
			if (res.ok) {
				if (backupConfigDirty.value) {
					await fetchWithAuth("/api/backups", {
						method: "POST",
						headers: { "Content-Type": "application/json" },
						body: JSON.stringify(backupConfig.value),
					});
					backupConfigDirty.value = false;
				}

				const failedDeletes = [];
				for (const filename of pendingBackupDeletes.value) {
					const delRes = await fetchWithAuth(
						"/api/backups/delete?file=" + encodeURIComponent(filename),
						{
							method: "POST",
						},
					);
					if (!delRes.ok) failedDeletes.push(filename);
				}
				pendingBackupDeletes.value = failedDeletes;
				await fetchBackups();

				configBaseline.value = JSON.stringify(config.value);
				updateDirtyState();
				isSaving.value = false;
				if (failedDeletes.length > 0) {
					setTimeout(
						() =>
							alert(
								"Saved with warnings: failed to delete backup file(s): " +
									failedDeletes.join(", "),
							),
						10,
					);
					return;
				}
				setTimeout(() => alert("Saved successfully!"), 10);
			} else {
				isSaving.value = false;
				const errText = await res.text();
				setTimeout(() => alert("Error saving configuration: " + errText), 10);
			}
		} catch (e) {
			isSaving.value = false;
			setTimeout(() => alert("Network error while saving"), 10);
		}
	};

	const fetchLogs = async () => {
		try {
			const res = await fetchWithAuth("/api/logs");
			if (res.ok) availableLogs.value = await res.json();
		} catch (e) {}
	};

	const fetchBackups = async () => {
		try {
			const res = await fetchWithAuth("/api/backups");
			if (res.ok) {
				const data = await res.json();
				availableBackups.value = filterPendingBackupDeletes(data.files || []);
				if (data.config) backupConfig.value = data.config;
			}
		} catch (e) {}
	};

	const authHeaders = () => {
		const headers = { "Content-Type": "application/json" };
		if (authToken.value) headers.Authorization = `Bearer ${authToken.value}`;
		return headers;
	};

	// Notification system (using shared composable)
	const notificationSystem = useNotifications({
		getAuthHeaders: authHeaders,
		onAuthError: () => checkAuthStatus(),
		isManager: false,
	});

	// Aliases for backwards compatibility
	const activeAlerts = notificationSystem.alertNotifications;
	const activeTodos = notificationSystem.todoNotifications;
	const totalNotifications = notificationSystem.totalActiveCount;

	const fetchNotifications = async () => {
		if (managedMode.value) return; // In managed mode, notifications are handled by manager
		await notificationSystem.fetchNotifications();
	};

	const dismissNotification = notificationSystem.dismissNotification;
	const snoozeNotification = notificationSystem.snoozeNotification;

	// Check if a PLC has bad tags based on actual tag status (not notifications)
	const plcHasBadTags = (plcName) => {
		if (!plcName) return false;
		return badTagsPLCs.value[plcName] > 0;
	};

	const isSuperadmin = computed(
		() => !!currentUser.value && currentUser.value.role === "superadmin",
	);
	const canManageUsers = computed(() => {
		if (!authEnabled.value || !currentUser.value) return false;
		return currentUser.value.role === "superadmin";
	});

	const syncSelfAuthForm = () => {
		selfNewUsername.value = currentUser.value?.username || "";
		selfNewPassword.value = "";
	};

	const loadAuthUsers = async () => {
		if (!authEnabled.value || !isLoggedIn.value || !canManageUsers.value) {
			authUsers.value = [];
			superadminPasswordDrafts.value = {};
			superadminUsernameDrafts.value = {};
			return;
		}
		try {
			const res = await fetch("/api/auth/users", { headers: authHeaders() });
			if (!res.ok) return;
			const users = (await res.json()) || [];
			authUsers.value = users;
			const usernameDrafts = {};
			const passwordDrafts = {};
			for (const u of users) {
				usernameDrafts[u.id] = u.username || "";
				passwordDrafts[u.id] = "";
			}
			superadminUsernameDrafts.value = usernameDrafts;
			superadminPasswordDrafts.value = passwordDrafts;
		} catch (e) {}
	};

	const changeOwnUsername = async () => {
		if (!authEnabled.value || !currentUser.value) return;
		try {
			const res = await fetch("/api/auth/users/change-username", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({
					userId: currentUser.value.id,
					newUsername: selfNewUsername.value,
				}),
			});
			if (!res.ok) {
				alert("Failed to change username: " + (await res.text()));
				return;
			}
			alert("Username updated. Please log in again.");
			await logout();
		} catch (e) {
			alert("Network error while changing username");
		}
	};

	const changeOwnPassword = async () => {
		if (!authEnabled.value || !currentUser.value) return;
		if (!selfNewPassword.value) {
			alert("Please enter a new password.");
			return;
		}
		try {
			const res = await fetch("/api/auth/users/change-password", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({
					userId: currentUser.value.id,
					newPassword: selfNewPassword.value,
				}),
			});
			if (!res.ok) {
				alert("Failed to change password: " + (await res.text()));
				return;
			}
			alert("Password updated. Please log in again.");
			await logout();
		} catch (e) {
			alert("Network error while changing password");
		}
	};

	const superadminChangeUsername = async (userId) => {
		if (!isSuperadmin.value) return;
		const newUsername = superadminUsernameDrafts.value[userId] || "";
		try {
			const res = await fetch("/api/auth/users/change-username", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({ userId, newUsername }),
			});
			if (!res.ok) {
				alert("Failed to change username: " + (await res.text()));
				return;
			}
			await loadAuthUsers();
			if (currentUser.value && currentUser.value.id === userId) {
				alert("Your username was updated. Please log in again.");
				await logout();
			}
		} catch (e) {
			alert("Network error while changing username");
		}
	};

	const superadminChangePassword = async (userId) => {
		if (!isSuperadmin.value) return;
		const newPassword = superadminPasswordDrafts.value[userId] || "";
		if (!newPassword) {
			alert("Please enter a new password.");
			return;
		}
		try {
			const res = await fetch("/api/auth/users/change-password", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({ userId, newPassword }),
			});
			if (!res.ok) {
				alert("Failed to change password: " + (await res.text()));
				return;
			}
			superadminPasswordDrafts.value[userId] = "";
			if (currentUser.value && currentUser.value.id === userId) {
				alert("Your password was updated. Please log in again.");
				await logout();
			}
		} catch (e) {
			alert("Network error while changing password");
		}
	};

	const superadminCreateUser = async () => {
		if (!isSuperadmin.value) return;
		if (!createUserUsername.value.trim()) {
			alert("Please enter a username.");
			return;
		}
		if (!createUserPassword.value) {
			alert("Please enter a password.");
			return;
		}
		try {
			const res = await fetch("/api/auth/users", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({
					username: createUserUsername.value.trim(),
					password: createUserPassword.value,
					role: createUserRole.value,
				}),
			});
			if (!res.ok) {
				alert("Failed to create user: " + (await res.text()));
				return;
			}
			createUserUsername.value = "";
			createUserPassword.value = "";
			createUserRole.value = "viewer";
			await loadAuthUsers();
		} catch (e) {
			alert("Network error while creating user");
		}
	};

	const superadminDeleteUser = async (userId, username) => {
		if (!isSuperadmin.value) return;
		if (!confirm(`Delete user \"${username}\"?`)) return;
		try {
			const res = await fetch("/api/auth/users/delete", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({ userId }),
			});
			if (!res.ok) {
				alert("Failed to delete user: " + (await res.text()));
				return;
			}
			await loadAuthUsers();
		} catch (e) {
			alert("Network error while deleting user");
		}
	};

	const saveBackupConfig = async () => {
		if (managedMode.value || !canEdit.value) return;
		backupConfigDirty.value = true;
		isDirty.value = true;
	};

	const createBackup = async () => {
		if (managedMode.value || !canEdit.value) return;
		backupBusy.value = true;
		try {
			const res = await fetchWithAuth("/api/backups/create", {
				method: "POST",
			});
			if (res.ok) {
				alert("Backup created successfully");
				await fetchBackups();
			}
		} catch (e) {}
		backupBusy.value = false;
	};

	const deleteBackup = async (filename) => {
		if (managedMode.value || !canEdit.value) return;
		if (!confirm(`Delete backup file ${filename}?`)) return;
		if (!pendingBackupDeletes.value.includes(filename)) {
			pendingBackupDeletes.value = [...pendingBackupDeletes.value, filename];
		}
		availableBackups.value = availableBackups.value.filter(
			(b) => b !== filename,
		);
		isDirty.value = true;
		alert("Backup deletion staged. Click 'Save Configuration' to apply.");
	};

	const restoreBackup = async (filename) => {
		if (managedMode.value || !canEdit.value) return;
		if (
			!confirm(
				`Stage configuration from backup ${filename} into the workspace?`,
			)
		)
			return;
		try {
			const res = await fetchWithAuth(
				"/api/backups/restore-preview?file=" + filename,
				{
					method: "POST",
				},
			);
			if (!res.ok) throw new Error(await res.text());
			const data = await res.json();
			config.value = normalizeConfig(data.config || {});
			isDirty.value = true;
			alert(
				"Backup configuration staged in workspace. Review changes, then click 'Save Configuration' to apply.",
			);
		} catch (e) {
			alert("Failed to stage backup restore: " + (e.message || e));
		}
	};

	const downloadBackup = async (filename) => {
		try {
			const res = await fetchWithAuth("/api/backups/download?file=" + filename);
			if (!res.ok) throw new Error("Download failed");
			const blob = await res.blob();
			triggerFileDownload(blob, filename);
		} catch (e) {
			alert("Download failed: " + e.message);
		}
	};

	const uploadDB = async (e) => {
		if (managedMode.value || !canEdit.value) return;
		const file = e.target.files[0];
		if (!file) return;
		if (!confirm(`Stage configuration from ${file.name} into the workspace?`)) {
			e.target.value = "";
			return;
		}
		const formData = new FormData();
		formData.append("file", file);
		try {
			const res = await fetchWithAuth("/api/restore-db-preview", {
				method: "POST",
				body: formData,
			});
			if (!res.ok) throw new Error(await res.text());
			const data = await res.json();
			config.value = normalizeConfig(data.config || {});
			isDirty.value = true;
			alert(
				"Uploaded DB configuration staged in workspace. Review changes, then click 'Save Configuration' to apply.",
			);
		} catch (e) {
			alert("Failed to stage uploaded DB: " + (e.message || e));
		}
		e.target.value = "";
	};

	const pollStatus = async () => {
		try {
			const res = await fetchWithAuth("/api/status");
			if (res.ok) {
				const data = await res.json();
				liveStatus.value = data.tags || {};
				queueSizeMB.value = data.queueSizeMB || 0;
				maxQueueMB.value = data.maxQueueMB || 100;
				badTagsPLCs.value = data.badTagsPLCs || {};

				if (data.workerId) {
					workerId.value = data.workerId;
				}

				if (typeof data.managedMode === "boolean") {
					managedMode.value = data.managedMode;
				}
			}
			// Fetch notifications (only in standalone mode)
			await fetchNotifications();
		} catch (e) {}
	};

	const selectNode = (type, idx) => {
		selectedType.value = type;
		selectedIdx.value = idx;
		if (type === "maintenance") {
			fetchLogs();
			fetchBackups();
			syncSelfAuthForm();
			loadAuthUsers();
		}
	};

	const addPLC = () => {
		config.value.plcs.push(createDefaultPLC());
		selectNode("plc", config.value.plcs.length - 1);
	};

	const deleteNode = (type) => {
		if (confirm("Delete this item?")) {
			if (type === "plc") {
				const deletedPlcName = config.value.plcs[selectedIdx.value].name;
				config.value.plcs.splice(selectedIdx.value, 1);
				config.value.agents.forEach((agent) => {
					if (agent.mappings) {
						agent.mappings = agent.mappings.filter(
							(m) => m.plcName !== deletedPlcName,
						);
					}
				});
			}
			if (type === "agent") config.value.agents.splice(selectedIdx.value, 1);
			selectedType.value = "";
			clearSelections();
		}
	};

	const addAgent = () => {
		config.value.agents.push(createDefaultAgent());
		selectNode("agent", config.value.agents.length - 1);
	};

	const exportWorkerConfigJson = async () => {
		const safeName = (workerName.value || "worker").replace(
			/[^a-z0-9_-]/gi,
			"_",
		);
		exportConfigJsonFile({ cfg: config.value, filePrefix: safeName });
	};

	const importWorkerConfigJson = async (e) => {
		if (managedMode.value || !canEdit.value) return;
		const file = e.target.files[0];
		if (!file) return;

		try {
			config.value = await importConfigFromFile(file);
			isDirty.value = true; // Explicitly flag as dirty so the Save button enables

			alert(
				"Configuration loaded into workspace! Review changes, then click 'Save Configuration' to apply.",
			);
		} catch (err) {
			alert("Failed to parse configuration file.");
		}

		e.target.value = "";
	};

	const cleanUpDuplicates = () => {
		if (managedMode.value || !canEdit.value) return;
		const { removedTags, removedMappings } = removeDuplicateTagsAndMappings(
			config.value,
		);
		isDirty.value = true;
		alert(
			`Cleanup staged! Removed ${removedTags} duplicate tags and ${removedMappings} duplicate mappings. Click 'Save Configuration' to apply.`,
		);
	};
	watch(
		() => activeAgent.value && activeAgent.value.publishMode,
		(mode) => {
			if (
				mode === "raw" &&
				activeAgent.value &&
				activeAgent.value.storeAndForward
			) {
				activeAgent.value.storeAndForward = false;
			}
		},
	);

	// Auth functions for standalone mode
	const checkAuthStatus = async () => {
		try {
			const res = await fetchWithAuth("/api/auth/status");
			if (res.ok) {
				const data = await res.json();
				authEnabled.value = data.authEnabled === true;
				if (!authEnabled.value) {
					isLoggedIn.value = true; // No auth required
					currentUser.value = null;
					return;
				}
				// If auth is enabled, check if we have a valid session
				if (authToken.value) {
					await validateSession();
				} else {
					isLoggedIn.value = false;
					currentUser.value = null;
				}
			}
		} catch (e) {
			// Auth endpoint not available, assume no auth
			authEnabled.value = false;
			isLoggedIn.value = true;
		}
	};

	const validateSession = async () => {
		if (!authToken.value) {
			isLoggedIn.value = false;
			return;
		}
		try {
			const res = await fetch("/api/auth/validate", {
				headers: { Authorization: `Bearer ${authToken.value}` },
			});
			if (res.ok) {
				const data = await res.json();
				isLoggedIn.value = true;
				currentUser.value = data.user;
				syncSelfAuthForm();
			} else {
				isLoggedIn.value = false;
				authToken.value = "";
				localStorage.removeItem("workerAuthToken");
				currentUser.value = null;
			}
		} catch (e) {
			isLoggedIn.value = false;
		}
	};

	const login = async () => {
		loginError.value = "";
		try {
			const res = await fetch("/api/auth/login", {
				method: "POST",
				headers: { "Content-Type": "application/json" },
				body: JSON.stringify({
					username: loginUsername.value,
					password: loginPassword.value,
				}),
			});
			if (res.ok) {
				const data = await res.json();
				authToken.value = data.token;
				localStorage.setItem("workerAuthToken", data.token);
				currentUser.value = data.user;
				isLoggedIn.value = true;
				syncSelfAuthForm();
				loginUsername.value = "";
				loginPassword.value = "";
			} else {
				const errData = await res.json().catch(() => ({}));
				loginError.value = errData.error || "Login failed";
			}
		} catch (e) {
			loginError.value = "Network error during login";
		}
	};

	const logout = async () => {
		try {
			await fetch("/api/auth/logout", {
				method: "POST",
				headers: { Authorization: `Bearer ${authToken.value}` },
			});
		} catch (e) {}
		authToken.value = "";
		localStorage.removeItem("workerAuthToken");
		currentUser.value = null;
		isLoggedIn.value = false;
		authUsers.value = [];
		superadminPasswordDrafts.value = {};
		superadminUsernameDrafts.value = {};
	};

	const canEdit = computed(() => {
		if (!authEnabled.value) return true;
		if (!currentUser.value) return false;
		return currentUser.value.role !== "viewer";
	});

	watch(
		() => [
			selectedType.value,
			authEnabled.value,
			isLoggedIn.value,
			canManageUsers.value,
		],
		() => {
			if (selectedType.value === "maintenance" && canManageUsers.value) {
				loadAuthUsers();
			}
		},
	);

	let pollInterval = null;
	const startPolling = () => {
		if (!pollInterval) pollInterval = setInterval(pollStatus, 2000);
	};
	const stopPolling = () => {
		if (pollInterval) {
			clearInterval(pollInterval);
			pollInterval = null;
		}
	};

	onMounted(() => {
		checkAuthStatus();
		setInterval(checkAuthStatus, 5000);
		fetchConfig();
		fetchWorkerName();
		pollStatus();
		startPolling();
		fetchLogs();
		fetchBackups();
		// Check for unshown critical notifications (toast popup) after initial load
		setTimeout(() => {
			if (!managedMode.value) {
				notificationSystem.checkForCriticalToasts();
			}
		}, 1500);

		// Pause heavy backend polling when the user switches tabs
		document.addEventListener("visibilitychange", () => {
			if (document.hidden) {
				stopPolling();
			} else {
				pollStatus(); // Instantly refresh data on return
				startPolling();
				if (!managedMode.value) {
					notificationSystem.checkForCriticalToasts();
				}
			}
		});
	});

	return {
		appMode,
		config,
		managedMode,
		workerName,
		workerNameDraft,
		renameEditing,
		isDirty,
		selectedType,
		selectedIdx,
		editorTitle,
		activePLC,
		activeAgent,
		availableLogs,
		availableBackups,
		backupConfig,
		backupBusy,
		saveWorkerName,
		saveConfig,
		selectNode,
		addPLC,
		deleteNode,
		addAgent,
		cleanUpDuplicates,
		saveBackupConfig,
		createBackup,
		deleteBackup,
		restoreBackup,
		downloadBackup,
		uploadDB,
		liveStatus,
		queueSizeMB,
		maxQueueMB,
		badTagsPLCs,
		updateDirtyState,
		exportWorkerConfigJson,
		importWorkerConfigJson,
		isSaving,
		// UI state
		isGlobalMenuOpen,
		workerId,
		totalEnabledTags,
		totalMappings,
		// Notifications (shared module)
		activeAlerts,
		activeTodos,
		totalNotifications,
		notificationSystem,
		fetchNotifications,
		dismissNotification,
		snoozeNotification,
		plcHasBadTags,
		// Auth exports
		authEnabled,
		isLoggedIn,
		currentUser,
		isSuperadmin,
		canManageUsers,
		loginError,
		loginUsername,
		loginPassword,
		login,
		logout,
		selfNewUsername,
		selfNewPassword,
		authUsers,
		superadminPasswordDrafts,
		superadminUsernameDrafts,
		createUserUsername,
		createUserPassword,
		createUserRole,
		changeOwnUsername,
		changeOwnPassword,
		superadminChangeUsername,
		superadminChangePassword,
		superadminCreateUser,
		superadminDeleteUser,
		canEdit,
	};
}
