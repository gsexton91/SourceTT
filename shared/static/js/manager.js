import {
	normalizeConfig,
	getConfigValidationErrors,
	createDirtyStateUpdater,
	createDefaultPLC,
	createDefaultAgent,
	exportConfigJsonFile,
	importConfigFromFile,
	removeDuplicateTagsAndMappings,
	triggerFileDownload,
	openTextInNewTab,
} from "./utils.js";
import {
	useNotifications,
	SEVERITY_LABELS,
	formatNotificationTime,
	getBadgeClass,
} from "./notifications.js";

const { ref, computed, onMounted, watch } = Vue;

export default function managerSetup() {
	const appMode = ref("manager");
	const isLoggedIn = ref(false);
	const authToken = ref(localStorage.getItem("authToken") || "");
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
	const PUSH_APPLY_GUARD_MS = 65000;
	const pendingPushGuards = ref({});
	const workerSearch = ref("");

	const isSuperadmin = computed(
		() => !!currentUser.value && currentUser.value.role === "superadmin",
	);
	const canEditWorkerTemplates = computed(
		() => !!currentUser.value && currentUser.value.role !== "viewer",
	);
	const canManageWorkerBackups = computed(
		() => !!currentUser.value && currentUser.value.role !== "viewer",
	);
	const canManageFleetBackups = computed(() => {
		if (!currentUser.value) return false;
		return (
			currentUser.value.role === "admin" ||
			currentUser.value.role === "superadmin"
		);
	});

	const syncSelfAuthForm = () => {
		selfNewUsername.value = currentUser.value?.username || "";
		selfNewPassword.value = "";
	};

	const clearPendingPushGuard = (workerId) => {
		if (!workerId || !pendingPushGuards.value[workerId]) return;
		const next = { ...pendingPushGuards.value };
		delete next[workerId];
		pendingPushGuards.value = next;
	};

	const markPendingPushGuard = (workerId, previousHash) => {
		if (!workerId) return;
		pendingPushGuards.value = {
			...pendingPushGuards.value,
			[workerId]: {
				previousHash: previousHash || "",
				startedAt: Date.now(),
			},
		};
	};

	const isPendingPushGuardActive = (workerId, currentHash) => {
		if (!workerId) return false;
		const entry = pendingPushGuards.value[workerId];
		if (!entry) return false;

		if (Date.now() - entry.startedAt > PUSH_APPLY_GUARD_MS) {
			clearPendingPushGuard(workerId);
			return false;
		}

		if (
			entry.previousHash &&
			currentHash &&
			currentHash !== entry.previousHash
		) {
			clearPendingPushGuard(workerId);
			return false;
		}

		return true;
	};

	let fleetPollInterval = null;
	const liveStatus = ref({});
	let workerStatusInterval = null;

	const fleetWorkers = ref([]);
	const pendingWorkers = ref([]);
	const selectedWorker = ref(null);
	const selectedPending = ref(null);
	const expandedClusterWorkerId = ref(null);
	const renameEditingWorkerId = ref("");
	const renameDraft = ref("");
	const renameSaving = ref(false);
	const isSaving = computed({
		get: () =>
			selectedWorker.value
				? !!isSavingMap.value[selectedWorker.value.workerId]
				: false,
		set: (val) => {
			if (selectedWorker.value)
				isSavingMap.value[selectedWorker.value.workerId] = val;
		},
	});

	const workerConfigs = ref({});
	const configBaselines = ref({});
	const isDirtyMap = ref({});
	const isSavingMap = ref({});
	const syncStateMap = ref({});

	const showPendingSidebar = ref(true);
	const typeFilter = ref("all"); // 'all', 'clusters', 'single'
	const statusFilter = ref("all"); // 'all', 'healthy', 'degraded', 'offline'
	const activeClusterDialog = ref(null);

	// Notification state - notificationSystem initialized after authHeaders/logout are defined
	let notificationSystem = null;
	const fleetNotifications = ref([]);
	const activeAlerts = computed(() =>
		fleetNotifications.value.filter(
			(n) => n.severity === "alert" && n.status === "active",
		),
	);
	const activeTodos = computed(() =>
		fleetNotifications.value.filter(
			(n) => n.severity === "todo" && n.status === "active",
		),
	);

	// Combined grouped notifications including pending workers as alerts
	const combinedGroupedNotifications = computed(() => {
		const groups = notificationSystem?.groupedNotifications?.value
			? [...notificationSystem.groupedNotifications.value]
			: [];

		// Add pending workers as an alert group
		if (pendingWorkers.value.length > 0) {
			const pendingItems = pendingWorkers.value.map((w) => ({
				alertKey: "pending_worker_" + w.workerId,
				severity: "alert",
				source: "manager",
				workerName: w.workerName || "Unknown Worker",
				workerId: w.workerId,
				message: `New worker "${w.workerName || "Unknown"}" is waiting to be adopted`,
				status: "active",
				isPendingWorker: true,
				pendingWorker: w,
			}));

			// Find existing alert group or create new one
			const alertGroupIdx = groups.findIndex((g) => g.severity === "alert");
			if (alertGroupIdx >= 0) {
				groups[alertGroupIdx] = {
					...groups[alertGroupIdx],
					items: [...pendingItems, ...groups[alertGroupIdx].items],
				};
			} else {
				// Insert after critical if exists, otherwise at start
				const criticalIdx = groups.findIndex((g) => g.severity === "critical");
				const insertIdx = criticalIdx >= 0 ? criticalIdx + 1 : 0;
				groups.splice(insertIdx, 0, {
					severity: "alert",
					items: pendingItems,
					icon: "🚨",
					label: "Alerts",
					class: "severity-alert",
				});
			}
		}

		return groups;
	});

	// Log tailing modal state
	const logTailModalOpen = ref(false);
	const logTailWorkerID = ref(null);
	const logTailWorkerName = ref("");
	const logTailContent = ref("");
	const logTailLoading = ref(false);
	const isGlobalMenuOpen = ref(false);
	const syncState = computed({
		get: () =>
			selectedWorker.value
				? syncStateMap.value[selectedWorker.value.workerId] || "synced"
				: "synced",
		set: (val) => {
			if (selectedWorker.value)
				syncStateMap.value[selectedWorker.value.workerId] = val;
		},
	});
	const checkSyncState = async () => {
		const workerAtRequest = selectedWorker.value;
		if (
			workerAtRequest &&
			!isDirtyMap.value[workerAtRequest.workerId] &&
			!isSavingMap.value[workerAtRequest.workerId]
		) {
			try {
				const res = await fetch(
					`/api/fleet/sync-state?workerId=${workerAtRequest.workerId}&isCluster=${workerAtRequest.isCluster}`,
				);
				if (res.ok) {
					const data = await res.json();
					syncStateMap.value[workerAtRequest.workerId] = data.state;
				}
			} catch (e) {
				console.error("Failed to check sync state:", e);
			}
		}
	};
	setInterval(checkSyncState, 2000);

	// Dynamic sync state checker for the UI button
	const isSyncingWithEdge = computed(() => {
		if (!selectedWorker.value) return false;
		const activeWorkerRow = fleetWorkers.value.find(
			(w) => w.workerId === selectedWorker.value.workerId,
		);
		const hashMismatch =
			activeWorkerRow &&
			activeWorkerRow.configHash !== selectedWorker.value.configHash;
		const pendingApply = isPendingPushGuardActive(
			selectedWorker.value.workerId,
			activeWorkerRow?.configHash || selectedWorker.value.configHash || "",
		);
		return hashMismatch || pendingApply;
	});

	const hasAnyPendingPushApply = computed(() => {
		const workerRowsById = new Map(
			fleetWorkers.value.map((w) => [w.workerId, w]),
		);
		return Object.keys(pendingPushGuards.value).some((workerId) => {
			const row = workerRowsById.get(workerId);
			return isPendingPushGuardActive(workerId, row?.configHash || "");
		});
	});

	const isManagerRestoreDisabled = computed(
		() => isDirty.value || hasAnyPendingPushApply.value,
	);

	const isWorkerRestoreDisabled = computed(
		() => !selectedWorker.value || isDirty.value || isSyncingWithEdge.value,
	);

	// Filter physical edge workers (ignores virtual cluster templates)
	const physicalWorkers = computed(() =>
		fleetWorkers.value.filter((w) => !w.isCluster),
	);
	const physicalWorkersCount = computed(() => physicalWorkers.value.length);

	// Calculate connection status strictly using physical edge workers
	const onlineCount = computed(
		() => physicalWorkers.value.filter((w) => w.status === "online").length,
	);
	const offlineCount = computed(
		() => physicalWorkers.value.filter((w) => w.status === "offline").length,
	);

	const sortOrder = ref("asc");

	const toggleSort = () => {
		sortOrder.value = sortOrder.value === "asc" ? "desc" : "asc";
	};

	const fleetClusters = computed(() =>
		fleetWorkers.value.filter((w) => w.isCluster),
	);
	const singleWorkers = computed(() =>
		fleetWorkers.value.filter((w) => !w.isCluster && !w.clusterId),
	);

	const displayedFleetClusters = computed(() => {
		let list = fleetClusters.value;
		if (workerSearch.value) {
			const s = workerSearch.value.toLowerCase();
			list = list.filter(
				(cluster) =>
					(cluster.workerName || "").toLowerCase().includes(s) ||
					(cluster.workerId || "").toLowerCase().includes(s),
			);
		}

		if (statusFilter.value !== "all") {
			list = list.filter((cluster) => {
				// Find all workers assigned to this cluster
				const assigned = fleetWorkers.value.filter(
					(w) => w.clusterId === cluster.workerId,
				);

				// Treat empty clusters as offline
				if (assigned.length === 0) return statusFilter.value === "offline";

				const onlineCount = assigned.filter(
					(w) => w.status === "online",
				).length;
				const total = assigned.length;

				if (statusFilter.value === "healthy") {
					return onlineCount === total; // All nodes online
				} else if (statusFilter.value === "degraded") {
					return onlineCount > 0 && onlineCount < total; // Partial nodes online
				} else if (statusFilter.value === "offline") {
					return onlineCount === 0; // All nodes offline
				}
				return true;
			});
		}

		return [...list].sort((a, b) => {
			const nameA = (a.workerName || "").toLowerCase();
			const nameB = (b.workerName || "").toLowerCase();
			if (nameA < nameB) return sortOrder.value === "asc" ? -1 : 1;
			if (nameA > nameB) return sortOrder.value === "asc" ? 1 : -1;
			return 0;
		});
	});

	const displayedFleetWorkers = computed(() => {
		let list = singleWorkers.value;
		if (workerSearch.value) {
			const s = workerSearch.value.toLowerCase();
			list = list.filter(
				(w) =>
					(w.workerName || "").toLowerCase().includes(s) ||
					(w.workerId || "").toLowerCase().includes(s),
			);
		}

		if (statusFilter.value === "healthy") {
			list = list.filter((w) => w.status === "online");
		} else if (statusFilter.value === "offline") {
			list = list.filter((w) => w.status === "offline");
		} else if (statusFilter.value === "degraded") {
			list = []; // Single workers cannot be degraded, so return empty
		}

		return [...list].sort((a, b) => {
			const nameA = (a.workerName || "").toLowerCase();
			const nameB = (b.workerName || "").toLowerCase();
			if (nameA < nameB) return sortOrder.value === "asc" ? -1 : 1;
			if (nameA > nameB) return sortOrder.value === "asc" ? 1 : -1;
			return 0;
		});
	});

	const createCluster = async () => {
		const clusterName = prompt("Enter a name for the new Cluster:");
		if (!clusterName) return;

		try {
			const res = await fetch("/api/fleet/create-cluster", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({ clusterName }),
			});
			if (res.ok) {
				await fetchWorkers();
				typeFilter.value = "clusters"; // <-- Changed from dashboardFilter
			} else if (res.status === 401) {
				logout();
			} else {
				alert("Failed to create cluster: " + (await res.text()));
			}
		} catch (e) {
			alert("Network error creating cluster");
		}
	};

	const assignWorkerToCluster = async (workerId, clusterId) => {
		if (!canEditWorkerTemplates.value) return;
		try {
			const res = await fetch("/api/fleet/assign-cluster", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({ workerId, clusterId }),
			});
			if (res.ok) {
				await fetchWorkers();
			} else if (res.status === 401) {
				logout();
			} else {
				alert("Failed to assign worker: " + (await res.text()));
			}
		} catch (e) {
			alert("Network error assigning worker");
		}
	};

	const activeClusterAddMenu = ref(null);

	const confirmAddWorkerToCluster = (worker, cluster) => {
		if (
			confirm(
				`Are you sure you want to add "${worker.workerName}" to the "${cluster.workerName}" cluster?\n\nIts current configuration will be wiped and replaced by the cluster's master configuration.`,
			)
		) {
			assignWorkerToCluster(worker.workerId, cluster.workerId);
		}
	};

	const confirmRemoveWorkerFromCluster = (worker, cluster) => {
		if (
			confirm(
				`Are you sure you want to detach "${worker.workerName}" from the "${cluster.workerName}" cluster?\n\nIt will be moved back to the single worker pool and its configuration will be wiped.`,
			)
		) {
			assignWorkerToCluster(worker.workerId, "");
		}
	};

	const workerConfig = computed({
		get: () =>
			selectedWorker.value
				? workerConfigs.value[selectedWorker.value.workerId]
				: { plcs: [], agents: [] },
		set: (val) => {
			if (selectedWorker.value)
				workerConfigs.value[selectedWorker.value.workerId] = val;
		},
	});
	const configBaseline = computed({
		get: () =>
			selectedWorker.value
				? configBaselines.value[selectedWorker.value.workerId]
				: "",
		set: (val) => {
			if (selectedWorker.value)
				configBaselines.value[selectedWorker.value.workerId] = val;
		},
	});
	const editorView = ref("");
	const editorIdx = ref(0);

	const isDirty = computed({
		get: () =>
			selectedWorker.value
				? !!isDirtyMap.value[selectedWorker.value.workerId]
				: false,
		set: (val) => {
			if (selectedWorker.value)
				isDirtyMap.value[selectedWorker.value.workerId] = val;
		},
	});

	const configValidationErrors = computed(() =>
		getConfigValidationErrors(workerConfig.value),
	);

	const confirmProceedWithUnsavedConfig = (actionLabel) => {
		const hasUnsavedWorkspaceChanges = isDirty.value;
		const hasPendingEdgeApply = !!selectedWorker.value
			? isPendingPushGuardActive(
					selectedWorker.value.workerId,
					selectedWorker.value.configHash || "",
				)
			: false;
		if (!hasUnsavedWorkspaceChanges && !hasPendingEdgeApply) return true;

		const workerLabel = selectedWorker.value?.workerName
			? `"${selectedWorker.value.workerName}"`
			: "the current worker";
		const warningDetail =
			hasUnsavedWorkspaceChanges && hasPendingEdgeApply
				? "You also have workspace edits and a recently pushed config that may not be applied on the edge worker yet."
				: hasUnsavedWorkspaceChanges
					? "You have workspace edits that are not saved yet."
					: "You recently pushed config and the edge worker may not have applied it yet (heartbeat delay window).";
		return confirm(
			`${warningDetail}\n\nTarget: ${workerLabel}.\n\nClick OK to continue ${actionLabel}, or Cancel to return and verify/save first.`,
		);
	};

	const updateDirtyState = createDirtyStateUpdater({
		getCurrentConfig: () => workerConfig.value,
		getBaseline: () => configBaseline.value,
		setDirty: (next) => {
			const workerId = selectedWorker.value?.workerId;
			const hasPendingDeletes =
				!!workerId &&
				(pendingWorkerBackupDeletes.value[workerId] || []).length > 0;
			const hasPendingBackupConfig =
				!!workerId && !!pendingWorkerBackupConfig.value[workerId];
			isDirty.value = next || hasPendingDeletes || hasPendingBackupConfig;
		},
	});

	const availableBackups = ref([]);
	const backupConfig = ref({
		daily: false,
		weekly: false,
		monthly: false,
		keepCount: 10,
	});
	const globalWorkerBackupConfig = ref({
		daily: true,
		weekly: true,
		monthly: false,
		keepCount: 15,
	});
	const backupBusy = ref(false);

	const workerBackups = ref([]);
	const workerLogs = ref([]);

	const fetchWorkerLogs = async (workerId) => {
		try {
			const res = await fetch(`/api/fleet/worker-logs?workerId=${workerId}`, {
				headers: authHeaders(),
			});
			if (res.ok) {
				workerLogs.value = (await res.json()) || [];
			}
		} catch (e) {
			console.error("Failed to fetch worker logs", e);
		}
	};

	const fetchSelectedWorkerStatus = async () => {
		// ONLY fetch if we are actually looking at a PLC
		if (
			!selectedWorker.value ||
			editorView.value !== "plc" ||
			!activePLC.value
		) {
			liveStatus.value = {};
			return;
		}

		try {
			// Append the specific PLC name to the request URL
			const res = await fetch(
				`/api/fleet/worker-status?workerId=${selectedWorker.value.workerId}&plcName=${encodeURIComponent(activePLC.value.name)}`,
				{
					headers: authHeaders(),
				},
			);
			if (res.ok) {
				const data = await res.json();
				liveStatus.value = data.tags || data || {};
			}
		} catch (e) {
			console.error("Failed to fetch selected worker live status", e);
		}
	};

	// Automatically start/stop streaming when a worker is opened or closed
	watch(selectedWorker, (newWorker) => {
		if (workerStatusInterval) {
			clearInterval(workerStatusInterval);
			workerStatusInterval = null;
		}
		liveStatus.value = {};

		if (newWorker) {
			fetchSelectedWorkerStatus();
			workerStatusInterval = setInterval(fetchSelectedWorkerStatus, 2000);
		}
	});

	const viewWorkerLog = async (filename) => {
		try {
			const res = await fetch(`/api/fleet/worker-logs/view?file=${filename}`, {
				headers: authHeaders(),
			});
			if (!res.ok) throw new Error("Failed to load log");

			const text = await res.text();
			openTextInNewTab(text);
		} catch (e) {
			alert("Failed to view log: " + e.message);
		}
	};

	const toggleClusterWorker = (workerId) => {
		expandedClusterWorkerId.value =
			expandedClusterWorkerId.value === workerId ? null : workerId;

		if (expandedClusterWorkerId.value) {
			fetchWorkerLogs(workerId);
		} else {
			workerLogs.value = [];
		}
	};

	const managerLogs = ref([]);

	const fetchManagerLogs = async () => {
		try {
			const res = await fetch("/api/system/logs", { headers: authHeaders() });
			if (res.ok) {
				managerLogs.value = (await res.json()) || [];
			}
		} catch (e) {
			console.error("Failed to fetch manager logs", e);
		}
	};

	const viewManagerLog = async (filename) => {
		try {
			const res = await fetch(`/api/system/logs/view?file=${filename}`, {
				headers: authHeaders(),
			});
			if (!res.ok) throw new Error("Failed to load log");

			const text = await res.text();
			openTextInNewTab(text);
		} catch (e) {
			alert("Failed to view log: " + e.message);
		}
	};

	const workerBackupConfig = ref({
		overrideGlobal: false,
		daily: false,
		weekly: false,
		monthly: false,
		keepCount: 10,
	});
	const workerBackupBusy = ref(false);
	const pendingWorkerBackupDeletes = ref({});
	const pendingWorkerBackupConfig = ref({});

	const activePLC = computed(() => {
		if (editorView.value === "plc" && workerConfig.value.plcs)
			return workerConfig.value.plcs[editorIdx.value] || null;
		return null;
	});

	const activeAgent = computed(() => {
		if (editorView.value === "agent" && workerConfig.value.agents)
			return workerConfig.value.agents[editorIdx.value] || null;
		return null;
	});

	const startPolling = () => {
		if (!fleetPollInterval) {
			fleetPollInterval = setInterval(() => {
				fetchWorkers();
				fetchNotifications();
				notificationSystem.checkForCriticalToasts();
			}, 30000);
		}
		if (selectedWorker.value && !workerStatusInterval)
			workerStatusInterval = setInterval(fetchSelectedWorkerStatus, 2000);
	};
	const stopPolling = () => {
		if (fleetPollInterval) {
			clearInterval(fleetPollInterval);
			fleetPollInterval = null;
		}
		if (workerStatusInterval) {
			clearInterval(workerStatusInterval);
			workerStatusInterval = null;
		}
	};

	const authHeaders = () => {
		const headers = { "Content-Type": "application/json" };
		if (authToken.value) headers["Authorization"] = `Bearer ${authToken.value}`;
		return headers;
	};

	const loadAuthUsers = async () => {
		if (!isLoggedIn.value || !isSuperadmin.value) {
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
		if (!currentUser.value) return;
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
			logout();
		} catch (e) {
			alert("Network error while changing username");
		}
	};

	const changeOwnPassword = async () => {
		if (!currentUser.value) return;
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
			logout();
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
				logout();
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
				logout();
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
				currentUser.value = data.user;
				syncSelfAuthForm();
				localStorage.setItem("authToken", data.token);
				isLoggedIn.value = true;
				fetchWorkers();
				startPolling();
			} else {
				loginError.value = (await res.text()) || "Login failed";
			}
		} catch (e) {
			loginError.value = "Connection failed";
		}
	};

	const logout = () => {
		authToken.value = "";
		currentUser.value = null;
		localStorage.removeItem("authToken");
		isLoggedIn.value = false;
		stopPolling();
		liveStatus.value = {};
	};

	// Initialize notification system now that authHeaders and logout are defined
	notificationSystem = useNotifications({
		getAuthHeaders: authHeaders,
		onAuthError: logout,
		isManager: true,
	});
	// Sync refs for backwards compatibility
	watch(
		notificationSystem.notifications,
		(newVal) => {
			fleetNotifications.value = newVal;
		},
		{ immediate: true },
	);

	const checkAuth = async () => {
		if (!authToken.value) {
			isLoggedIn.value = false;
			return;
		}
		try {
			const res = await fetch("/api/auth/me", { headers: authHeaders() });
			if (res.ok) {
				currentUser.value = await res.json();
				syncSelfAuthForm();
				isLoggedIn.value = true;
			} else {
				logout();
			}
		} catch (e) {
			logout();
		}
	};

	const fetchWorkers = async () => {
		if (!isLoggedIn.value) return;
		try {
			const [workersRes, pendingRes] = await Promise.all([
				fetch("/api/fleet/workers", { headers: authHeaders() }),
				fetch("/api/fleet/pending", { headers: authHeaders() }),
			]);
			if (workersRes.ok) {
				const workers = (await workersRes.json()) || [];
				fleetWorkers.value = workers;
				const knownIds = new Set(workers.map((w) => w.workerId));
				Object.keys(pendingPushGuards.value).forEach((workerId) => {
					if (!knownIds.has(workerId)) {
						clearPendingPushGuard(workerId);
						return;
					}
					const row = workers.find((w) => w.workerId === workerId);
					isPendingPushGuardActive(workerId, row?.configHash || "");
				});
				if (selectedWorker.value) {
					const updated = workers.find(
						(w) => w.workerId === selectedWorker.value.workerId,
					);
					if (updated) {
						selectedWorker.value.status = updated.status;
						selectedWorker.value.lastHeartbeat = updated.lastHeartbeat;
						selectedWorker.value.queueSizeMB = updated.queueSizeMB;
						selectedWorker.value.maxQueueMB = updated.maxQueueMB;
						selectedWorker.value.configHash = updated.configHash;
						selectedWorker.value.badTagsPLCs = updated.badTagsPLCs;
					}
				}
			} else if (workersRes.status === 401) {
				logout();
				return;
			}
			if (pendingRes.ok) pendingWorkers.value = (await pendingRes.json()) || [];
		} catch (e) {}
	};

	// Use shared notification functions
	const fetchNotifications = async () => {
		if (!isLoggedIn.value) return;
		await notificationSystem.fetchNotifications();
	};

	const dismissNotification = notificationSystem.dismissNotification;
	const snoozeNotification = notificationSystem.snoozeNotification;

	const workerHasActiveAlerts = (workerId) => {
		return (
			notificationSystem.hasNotificationsForWorker(workerId, "alert") ||
			notificationSystem.hasNotificationsForWorker(workerId, "critical")
		);
	};

	// Check if a worker has bad tags based on actual tag status (not notifications)
	const workerHasBadTags = (workerId) => {
		const worker = fleetWorkers.value.find((w) => w.workerId === workerId);
		if (!worker || !worker.badTagsPLCs) return false;
		return Object.keys(worker.badTagsPLCs).length > 0;
	};

	// Check if a specific PLC has bad tags based on actual tag status (not notifications)
	// For clusters, aggregates across all assigned workers
	const plcHasBadTags = (plcName) => {
		if (!selectedWorker.value || !plcName) return false;

		// For clusters, check all workers assigned to this cluster
		if (selectedWorker.value.isCluster) {
			const assignedWorkers = fleetWorkers.value.filter(
				(w) => w.clusterId === selectedWorker.value.workerId,
			);
			return assignedWorkers.some(
				(w) => w.badTagsPLCs && w.badTagsPLCs[plcName] > 0,
			);
		}

		// For single workers, check directly
		const worker = fleetWorkers.value.find(
			(w) => w.workerId === selectedWorker.value.workerId,
		);
		if (!worker || !worker.badTagsPLCs) return false;
		return worker.badTagsPLCs[plcName] > 0;
	};

	const openLogTailModal = async (worker) => {
		logTailWorkerID.value = worker.workerId;
		logTailWorkerName.value = worker.workerName;
		logTailContent.value = "";
		logTailLoading.value = true;
		logTailModalOpen.value = true;

		try {
			const res = await fetch(
				`/api/fleet/worker-logs/tail/${worker.workerId}`,
				{ headers: authHeaders() },
			);
			if (res.ok) {
				const data = await res.json();
				if (data.lines && Array.isArray(data.lines)) {
					logTailContent.value = data.lines.join("\n");
				} else if (data.message) {
					logTailContent.value = data.message;
				} else {
					logTailContent.value = JSON.stringify(data, null, 2);
				}
			} else {
				logTailContent.value = "Failed to load logs: " + (await res.text());
			}
		} catch (e) {
			logTailContent.value = "Failed to load logs: " + e.message;
		}
		logTailLoading.value = false;
	};

	const closeLogTailModal = () => {
		logTailModalOpen.value = false;
		logTailWorkerID.value = null;
		logTailWorkerName.value = "";
		logTailContent.value = "";
	};

	const fetchManagerBackups = async () => {
		try {
			const res = await fetch("/api/backups", { headers: authHeaders() });
			if (res.ok) {
				const data = await res.json();
				availableBackups.value = data.files || [];
				if (data.config) backupConfig.value = data.config;
				if (data.globalWorkerConfig)
					globalWorkerBackupConfig.value = data.globalWorkerConfig;
			}
		} catch (e) {}
	};

	const saveManagerBackupConfig = async () => {
		if (!canManageFleetBackups.value) return;
		try {
			await fetch("/api/backups", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify(backupConfig.value),
			});
		} catch (e) {}
	};

	const saveGlobalWorkerBackupConfig = async () => {
		if (!canManageFleetBackups.value) return;
		try {
			await fetch("/api/backups/workers/global", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify(globalWorkerBackupConfig.value),
			});
		} catch (e) {}
	};

	const createManagerBackup = async () => {
		if (!canManageFleetBackups.value) return;
		backupBusy.value = true;
		try {
			const res = await fetch("/api/backups/create", {
				method: "POST",
				headers: authHeaders(),
			});
			if (res.ok) {
				alert("Global fleet backup created successfully");
				fetchManagerBackups();
			}
		} catch (e) {}
		backupBusy.value = false;
	};

	const deleteManagerBackup = async (filename) => {
		if (!canManageFleetBackups.value) return;
		if (!confirm(`Delete backup file ${filename}?`)) return;
		try {
			const res = await fetch("/api/backups/delete?file=" + filename, {
				method: "POST",
				headers: authHeaders(),
			});
			if (res.ok) fetchManagerBackups();
		} catch (e) {}
	};

	const restoreManagerBackup = async (filename) => {
		if (!canManageFleetBackups.value) return;
		if (!confirmProceedWithUnsavedConfig("with the restore")) return;
		if (
			!confirm(
				`Completely roll back the entire Tag Publisher Manager to ${filename}? Active workers will re-sync configuration templates automatically.`,
			)
		)
			return;
		try {
			await fetch("/api/backups/restore?file=" + filename, {
				method: "POST",
				headers: authHeaders(),
			});
			alert("Fleet Database Restored. System is reloading...");
			setTimeout(() => location.reload(), 3000);
		} catch (e) {
			setTimeout(() => location.reload(), 3000);
		}
	};

	const downloadManagerBackup = async (filename) => {
		try {
			const res = await fetch("/api/backups/download?file=" + filename, {
				headers: authHeaders(),
			});
			if (!res.ok) throw new Error("Download unauthorized or failed");
			const blob = await res.blob();
			triggerFileDownload(blob, filename);
		} catch (e) {
			alert("Download failed: " + e.message);
		}
	};

	const uploadManagerDB = async (e) => {
		if (!canManageFleetBackups.value) {
			e.target.value = "";
			return;
		}
		const file = e.target.files[0];
		if (!file) return;
		if (
			!confirm(`Overwrite entire fleet tracking database with ${file.name}?`)
		) {
			e.target.value = "";
			return;
		}
		const formData = new FormData();
		formData.append("file", file);
		try {
			await fetch("/api/restore-db", {
				method: "POST",
				headers: { Authorization: `Bearer ${authToken.value}` },
				body: formData,
			});
			alert("Database uploaded. Page will reload.");
			setTimeout(() => location.reload(), 2000);
		} catch (e) {
			setTimeout(() => location.reload(), 2000);
		}
	};

	const fetchWorkerBackups = async (workerId) => {
		try {
			const res = await fetch(`/api/backups/workers/${workerId}`, {
				headers: authHeaders(),
			});
			if (res.ok) {
				const data = await res.json();
				workerBackups.value = data.files || [];
				if (data.config) workerBackupConfig.value = data.config;
			}
		} catch (e) {}
	};

	const saveWorkerBackupConfig = async () => {
		if (!selectedWorker.value || !canManageWorkerBackups.value) return;
		pendingWorkerBackupConfig.value = {
			...pendingWorkerBackupConfig.value,
			[selectedWorker.value.workerId]: true,
		};
		isDirty.value = true;
	};

	const createWorkerBackup = async () => {
		if (!selectedWorker.value || !canManageWorkerBackups.value) return;
		workerBackupBusy.value = true;
		try {
			const res = await fetch(
				`/api/backups/workers/${selectedWorker.value.workerId}/create`,
				{ method: "POST", headers: authHeaders() },
			);
			if (res.ok) {
				fetchWorkerBackups(selectedWorker.value.workerId);
			}
		} catch (e) {}
		workerBackupBusy.value = false;
	};

	const deleteWorkerBackup = async (filename) => {
		if (
			!selectedWorker.value ||
			!canManageWorkerBackups.value ||
			!confirm(`Delete worker backup ${filename}?`)
		)
			return;
		const workerId = selectedWorker.value.workerId;
		const current = pendingWorkerBackupDeletes.value[workerId] || [];
		if (!current.includes(filename)) {
			pendingWorkerBackupDeletes.value = {
				...pendingWorkerBackupDeletes.value,
				[workerId]: [...current, filename],
			};
		}
		workerBackups.value = workerBackups.value.filter((b) => b !== filename);
		isDirty.value = true;
		alert(
			"Backup deletion staged. Click 'Save Configuration (Draft)' to apply.",
		);
	};

	const restoreWorkerBackup = async (filename) => {
		if (
			!selectedWorker.value ||
			!canManageWorkerBackups.value ||
			!confirmProceedWithUnsavedConfig("with the restore") ||
			!confirm(
				`Restore this worker's configuration to ${filename}? This will overwrite your current workspace changes.`,
			)
		)
			return;
		try {
			const res = await fetch(
				`/api/backups/workers/${selectedWorker.value.workerId}/restore?file=${filename}`,
				{ method: "POST", headers: authHeaders() },
			);
			if (res.ok) {
				const data = await res.json();
				workerConfig.value = normalizeConfig(data.config);
				isDirty.value = true;
				alert(
					"Configuration restored to workspace! Review changes, then click 'Save & Push Config' to deploy to the edge.",
				);
			} else {
				alert("Restore failed: " + (await res.text()));
			}
		} catch (e) {}
	};

	const downloadWorkerBackup = async (filename) => {
		if (!selectedWorker.value) return;
		try {
			const res = await fetch(
				`/api/backups/workers/${selectedWorker.value.workerId}/download?file=${filename}`,
				{ headers: authHeaders() },
			);
			if (!res.ok) throw new Error("Download unauthorized or failed");
			const blob = await res.blob();
			triggerFileDownload(blob, filename);
		} catch (e) {
			alert("Download failed: " + e.message);
		}
	};

	const exportWorkerConfigJson = async () => {
		if (!selectedWorker.value) return;
		const safeName = (selectedWorker.value.workerName || "worker").replace(
			/[^a-z0-9_-]/gi,
			"_",
		);
		exportConfigJsonFile({ cfg: workerConfig.value, filePrefix: safeName });
	};

	const importWorkerConfigJson = async (e) => {
		if (!canEditWorkerTemplates.value) {
			e.target.value = "";
			return;
		}
		const file = e.target.files[0];
		if (!file) return;
		try {
			workerConfig.value = await importConfigFromFile(file);
			isDirty.value = true;
			alert("Configuration loaded! Save to deploy.");
		} catch (err) {
			alert("Failed to parse configuration file.");
		}
		e.target.value = "";
	};

	const adoptWorker = async (worker) => {
		try {
			const res = await fetch("/api/fleet/adopt-pending", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({ workerId: worker.workerId }),
			});
			if (res.ok) {
				selectedPending.value = null;
				await fetchWorkers();
			} else if (res.status === 401) {
				logout();
			}
		} catch (e) {}
	};

	const removeWorker = async () => {
		if (!canEditWorkerTemplates.value) return;
		if (!selectedWorker.value) return;
		if (!confirm(`Remove "${selectedWorker.value.workerName}" from the fleet?`))
			return;
		try {
			const res = await fetch("/api/fleet/remove", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({ workerId: selectedWorker.value.workerId }),
			});
			if (res.ok) {
				selectedWorker.value = null;
				editorView.value = "";
				await fetchWorkers();
			} else if (res.status === 401) {
				logout();
			}
		} catch (e) {}
	};

	const deleteCluster = async () => {
		if (!canEditWorkerTemplates.value) return;
		if (!selectedWorker.value || !selectedWorker.value.isCluster) return;

		if (
			!confirm(
				`Are you sure you want to delete the cluster "${selectedWorker.value.workerName}"?\n\nAll assigned workers will be safely detached and returned to the single worker pool.`,
			)
		)
			return;

		try {
			// 1. Safely detach all assigned workers first
			const assignedWorkers = fleetWorkers.value.filter(
				(w) => w.clusterId === selectedWorker.value.workerId,
			);
			for (const worker of assignedWorkers) {
				await assignWorkerToCluster(worker.workerId, "");
			}

			// 2. Now delete the cluster template itself
			const res = await fetch("/api/fleet/remove", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({ workerId: selectedWorker.value.workerId }),
			});

			if (res.ok) {
				selectedWorker.value = null;
				editorView.value = "";
				await fetchWorkers();
			} else if (res.status === 401) {
				logout();
			} else {
				alert("Failed to delete cluster: " + (await res.text()));
			}
		} catch (e) {
			alert("Network error deleting cluster");
		}
	};

	const startRenameWorker = (worker) => {
		renameEditingWorkerId.value = worker.workerId;
		renameDraft.value = worker.workerName || "";
	};

	const cancelRenameWorker = () => {
		renameEditingWorkerId.value = "";
		renameDraft.value = "";
		renameSaving.value = false;
	};

	const saveRenameWorker = async (worker) => {
		if (renameSaving.value) return;
		const trimmed = (renameDraft.value || "").trim();
		if (!trimmed) {
			alert("Worker name cannot be empty.");
			return;
		}
		renameSaving.value = true;
		try {
			const res = await fetch("/api/fleet/rename-worker", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({
					workerId: worker.workerId,
					workerName: trimmed,
				}),
			});
			if (res.ok) {
				if (selectedWorker.value?.workerId === worker.workerId)
					selectedWorker.value.workerName = trimmed;
				await fetchWorkers();
				cancelRenameWorker();
			} else if (res.status === 401) {
				logout();
			}
		} catch (e) {
			alert("Rename request failed");
		} finally {
			renameSaving.value = false;
		}
	};

	const saveAndPushConfig = async () => {
		const targetWorker = selectedWorker.value;
		if (!targetWorker) return;
		if (!canEditWorkerTemplates.value) return;
		const workerId = targetWorker.workerId;

		if (configValidationErrors.value.length > 0) {
			alert(
				"Cannot Save Configuration:\n\n• " +
					configValidationErrors.value.join("\n• "),
			);
			return;
		}

		isSavingMap.value[workerId] = true;
		try {
			const res = await fetch("/api/fleet/push-config", {
				method: "POST",
				headers: authHeaders(),
				body: JSON.stringify({
					workerId: workerId,
					config: workerConfigs.value[workerId],
				}),
			});

			if (res.ok) {
				if (canManageWorkerBackups.value) {
					if (pendingWorkerBackupConfig.value[workerId]) {
						await fetch(`/api/backups/workers/${workerId}/config`, {
							method: "POST",
							headers: authHeaders(),
							body: JSON.stringify(workerBackupConfig.value),
						});
						const nextBackupCfg = { ...pendingWorkerBackupConfig.value };
						delete nextBackupCfg[workerId];
						pendingWorkerBackupConfig.value = nextBackupCfg;
					}

					const pendingDeletes =
						pendingWorkerBackupDeletes.value[workerId] || [];
					for (const filename of pendingDeletes) {
						await fetch(
							`/api/backups/workers/${workerId}/delete?file=${filename}`,
							{ method: "POST", headers: authHeaders() },
						);
					}
					if (pendingDeletes.length > 0) {
						const next = { ...pendingWorkerBackupDeletes.value };
						delete next[workerId];
						pendingWorkerBackupDeletes.value = next;
					}
				}

				markPendingPushGuard(workerId, targetWorker.configHash || "");
				configBaselines.value[workerId] = JSON.stringify(
					workerConfigs.value[workerId],
				);
				isDirtyMap.value[workerId] = false;
				await fetchWorkers();
			} else if (res.status === 401) {
				logout();
			} else {
				const errText = await res.text();
				console.error("Failed to save: " + errText);
			}
		} catch (e) {
			console.error("Save failed:", e);
		} finally {
			isSavingMap.value[workerId] = false;
		}
	};

	const selectDashboard = () => {
		selectedWorker.value = null;
		selectedPending.value = null;
		editorView.value = "";
	};
	const selectMaintenance = () => {
		selectedWorker.value = null;
		selectedPending.value = null;
		editorView.value = "maintenance";
		fetchManagerBackups();
		fetchManagerLogs();
		syncSelfAuthForm();
		loadAuthUsers();
	};

	const selectWorker = (worker) => {
		selectedWorker.value = worker;
		selectedPending.value = null;
		editorView.value = "";

		const cached = workerConfigs.value[worker.workerId];
		const cachedIsEmpty =
			!cached || (!cached.plcs?.length && !cached.agents?.length);
		const serverHasConfig =
			worker.config &&
			(worker.config.plcs?.length || worker.config.agents?.length);

		// Load config if not cached, or if cached is empty but server has data
		if (!cached || (cachedIsEmpty && serverHasConfig)) {
			workerConfigs.value[worker.workerId] = normalizeConfig(worker.config);
			configBaselines.value[worker.workerId] = JSON.stringify(
				workerConfigs.value[worker.workerId],
			);
			isDirtyMap.value[worker.workerId] = false;
			isSavingMap.value[worker.workerId] = false;
			syncStateMap.value[worker.workerId] = "synced";
		}
		checkSyncState();
		fetchWorkerBackups(worker.workerId);
		fetchWorkerLogs(worker.workerId);
	};

	const selectPending = (worker) => {
		selectedPending.value = worker;
		selectedWorker.value = null;
		editorView.value = "";
	};
	const formatTime = (ts) => (ts ? new Date(ts).toLocaleString() : "-");
	const countTags = (worker) => {
		if (!worker.config || !worker.config.plcs) return 0;
		return worker.config.plcs.reduce((sum, p) => {
			if (!p.enabled || !p.tags) return sum;
			return sum + p.tags.filter((t) => t.enabled).length;
		}, 0);
	};

	const countActiveMappings = (worker) => {
		if (!worker.config || !worker.config.agents) return 0;
		return worker.config.agents.reduce((sum, agent) => {
			if (!agent.enabled || !agent.mappings) return sum;
			return sum + agent.mappings.filter((m) => m.enabled).length;
		}, 0);
	};

	const getClusterHealth = (clusterId) => {
		const assigned = fleetWorkers.value.filter(
			(w) => w.clusterId === clusterId,
		);
		const total = assigned.length;
		if (total === 0) return { text: "Offline", class: "badge-status-offline" };

		const online = assigned.filter((w) => w.status === "online").length;
		if (online === 0) return { text: "Offline", class: "badge-status-offline" };

		// Check if any online workers have bad tags (from actual tag status, not notifications)
		const hasDegradedWorker = assigned.some(
			(w) =>
				w.status === "online" &&
				w.badTagsPLCs &&
				Object.keys(w.badTagsPLCs).length > 0,
		);
		if (hasDegradedWorker)
			return { text: "Degraded", class: "badge-status-degraded" };

		if (online === total)
			return { text: "Healthy", class: "badge-status-healthy" };
		return { text: "Degraded", class: "badge-status-degraded" };
	};

	const getWorkerHealth = (worker) => {
		// Handle both object and string (for backwards compat)
		const status = typeof worker === "object" ? worker.status : worker;

		if (status !== "online")
			return { text: "Offline", class: "badge-status-offline" };

		// Check for bad tags based on actual tag status (not notifications)
		if (
			typeof worker === "object" &&
			worker.badTagsPLCs &&
			Object.keys(worker.badTagsPLCs).length > 0
		)
			return { text: "Degraded", class: "badge-status-degraded" };

		return { text: "Healthy", class: "badge-status-healthy" };
	};
	const editPLC = (idx) => {
		editorView.value = "plc";
		editorIdx.value = idx;
		liveStatus.value = {};
		fetchSelectedWorkerStatus();
	};
	const editAgent = (idx) => {
		editorView.value = "agent";
		editorIdx.value = idx;
	};

	const addPLC = () => {
		if (!canEditWorkerTemplates.value) return;
		if (!workerConfig.value.plcs) workerConfig.value.plcs = [];
		workerConfig.value.plcs.push(createDefaultPLC());
		editPLC(workerConfig.value.plcs.length - 1);
	};

	const deletePLC = () => {
		if (!canEditWorkerTemplates.value) return;
		if (confirm("Delete this PLC?")) {
			workerConfig.value.plcs.splice(editorIdx.value, 1);
			editorView.value = "";
		}
	};

	const addAgent = () => {
		if (!canEditWorkerTemplates.value) return;
		if (!workerConfig.value.agents) workerConfig.value.agents = [];
		workerConfig.value.agents.push(createDefaultAgent());
		editAgent(workerConfig.value.agents.length - 1);
	};

	const deleteAgent = () => {
		if (!canEditWorkerTemplates.value) return;
		if (confirm("Delete this MQTT Agent?")) {
			workerConfig.value.agents.splice(editorIdx.value, 1);
			editorView.value = "";
		}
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

	const cleanUpDuplicates = () => {
		if (!canEditWorkerTemplates.value) return;
		const { removedTags, removedMappings } = removeDuplicateTagsAndMappings(
			workerConfig.value,
		);
		isDirty.value = true;
		alert(
			`Cleanup staged! Removed ${removedTags} duplicate tags and ${removedMappings} duplicate mappings. Click 'Save Configuration (Draft)' to apply.`,
		);
	};

	onMounted(async () => {
		await checkAuth();
		if (isLoggedIn.value) {
			fetchWorkers();
			fetchNotifications();
			// Check for unshown critical notifications (toast popup)
			setTimeout(() => notificationSystem.checkForCriticalToasts(), 1000);
			startPolling();
		}
		document.addEventListener("visibilitychange", () => {
			if (document.hidden) {
				stopPolling();
			} else if (isLoggedIn.value) {
				fetchWorkers();
				fetchNotifications();
				notificationSystem.checkForCriticalToasts();
				startPolling();
			}
		});
	});

	return {
		appMode,
		isLoggedIn,
		currentUser,
		isSuperadmin,
		canEditWorkerTemplates,
		canManageWorkerBackups,
		canManageFleetBackups,
		loginError,
		loginUsername,
		loginPassword,
		login,
		logout,
		fleetWorkers,
		pendingWorkers,
		selectedWorker,
		selectedPending,
		renameEditingWorkerId,
		renameDraft,
		renameSaving,
		workerConfig,
		editorView,
		editorIdx,
		onlineCount,
		offlineCount,
		activePLC,
		activeAgent,
		isDirty,
		availableBackups,
		backupConfig,
		globalWorkerBackupConfig,
		backupBusy,
		workerBackups,
		workerBackupConfig,
		workerBackupBusy,
		saveManagerBackupConfig,
		saveGlobalWorkerBackupConfig,
		createManagerBackup,
		deleteManagerBackup,
		restoreManagerBackup,
		uploadManagerDB,
		saveWorkerBackupConfig,
		createWorkerBackup,
		deleteWorkerBackup,
		restoreWorkerBackup,
		downloadManagerBackup,
		downloadWorkerBackup,
		exportWorkerConfigJson,
		importWorkerConfigJson,
		adoptWorker,
		removeWorker,
		startRenameWorker,
		cancelRenameWorker,
		saveRenameWorker,
		saveAndPushConfig,
		formatTime,
		countTags,
		selectDashboard,
		selectMaintenance,
		selectWorker,
		selectPending,
		addPLC,
		editPLC,
		deletePLC,
		addAgent,
		editAgent,
		deleteAgent,
		cleanUpDuplicates,
		displayedFleetWorkers,
		fleetClusters,
		displayedFleetClusters,
		createCluster,
		singleWorkers,
		activeClusterAddMenu,
		confirmAddWorkerToCluster,
		confirmRemoveWorkerFromCluster,
		isSyncingWithEdge,
		hasAnyPendingPushApply,
		isManagerRestoreDisabled,
		isWorkerRestoreDisabled,
		sortOrder,
		toggleSort,
		physicalWorkersCount,
		deleteCluster,
		expandedClusterWorkerId,
		toggleClusterWorker,
		updateDirtyState,
		workerLogs,
		viewWorkerLog,
		managerLogs,
		viewManagerLog,
		liveStatus,
		isSaving,
		showPendingSidebar,
		typeFilter,
		statusFilter,
		countActiveMappings,
		getClusterHealth,
		getWorkerHealth,
		activeClusterDialog,
		workerSearch,
		isGlobalMenuOpen,
		syncState,
		// Notifications (shared module)
		fleetNotifications,
		activeAlerts,
		activeTodos,
		combinedGroupedNotifications,
		fetchNotifications,
		dismissNotification,
		snoozeNotification,
		workerHasActiveAlerts,
		workerHasBadTags,
		plcHasBadTags,
		notificationSystem,
		// Log tail modal
		logTailModalOpen,
		logTailWorkerID,
		logTailWorkerName,
		logTailContent,
		logTailLoading,
		openLogTailModal,
		closeLogTailModal,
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
	};
}
