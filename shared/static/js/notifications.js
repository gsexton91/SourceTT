/**
 * Shared notification system for both Manager and Worker UIs.
 * Handles severity levels, API calls, toast popups, and state management.
 */

const { ref, computed, watch } = Vue;

// ─────────────────────────────────────────────────────────────────────────────
// SEVERITY CONSTANTS (must match backend shared/notifications.go)
// ─────────────────────────────────────────────────────────────────────────────

export const SEVERITY = {
	CRITICAL: 0,
	ALERT: 1,
	TODO: 2,
	REMINDER: 3,
	INFO: 4,
};

export const SEVERITY_NAMES = {
	[SEVERITY.CRITICAL]: "critical",
	[SEVERITY.ALERT]: "alert",
	[SEVERITY.TODO]: "todo",
	[SEVERITY.REMINDER]: "reminder",
	[SEVERITY.INFO]: "info",
};

export const SEVERITY_LABELS = {
	critical: { icon: "🔴", label: "Critical", class: "severity-critical" },
	alert: { icon: "🚨", label: "Alerts", class: "severity-alert" },
	todo: { icon: "📋", label: "To-Do", class: "severity-todo" },
	reminder: { icon: "⏰", label: "Reminders", class: "severity-reminder" },
	info: { icon: "ℹ️", label: "Info", class: "severity-info" },
};

// Severities that can be dismissed or snoozed (todo and below)
export const DISMISSABLE_SEVERITIES = ["todo", "reminder", "info"];

// ─────────────────────────────────────────────────────────────────────────────
// NOTIFICATION COMPOSABLE
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Creates a notification state manager for use in Vue components.
 * @param {Object} options
 * @param {Function} options.getAuthHeaders - Function returning auth headers for API calls
 * @param {Function} options.onAuthError - Callback when 401 is received
 * @param {boolean} options.isManager - True if running in manager mode
 * @returns {Object} Notification state and methods
 */
export function useNotifications({
	getAuthHeaders,
	onAuthError,
	isManager = false,
}) {
	const notifications = ref([]);
	const toastQueue = ref([]);
	const currentToast = ref(null);
	let toastTimeoutId = null;

	// ─────────────────────────────────────────────────────────────────────────
	// COMPUTED FILTERS BY SEVERITY
	// ─────────────────────────────────────────────────────────────────────────

	const criticalNotifications = computed(() =>
		notifications.value.filter(
			(n) => n.severity === "critical" && n.status === "active",
		),
	);

	const alertNotifications = computed(() =>
		notifications.value.filter(
			(n) => n.severity === "alert" && n.status === "active",
		),
	);

	const todoNotifications = computed(() =>
		notifications.value.filter(
			(n) => n.severity === "todo" && n.status === "active",
		),
	);

	const reminderNotifications = computed(() =>
		notifications.value.filter(
			(n) => n.severity === "reminder" && n.status === "active",
		),
	);

	const infoNotifications = computed(() =>
		notifications.value.filter(
			(n) => n.severity === "info" && n.status === "active",
		),
	);

	const activeNotifications = computed(() =>
		notifications.value.filter((n) => n.status === "active"),
	);

	const totalActiveCount = computed(() => activeNotifications.value.length);

	const hasCriticalOrAlert = computed(
		() =>
			criticalNotifications.value.length > 0 ||
			alertNotifications.value.length > 0,
	);

	// Group notifications by severity for display
	const groupedNotifications = computed(() => {
		const groups = [];

		if (criticalNotifications.value.length > 0) {
			groups.push({
				severity: "critical",
				items: criticalNotifications.value,
				...SEVERITY_LABELS.critical,
			});
		}
		if (alertNotifications.value.length > 0) {
			groups.push({
				severity: "alert",
				items: alertNotifications.value,
				...SEVERITY_LABELS.alert,
			});
		}
		if (todoNotifications.value.length > 0) {
			groups.push({
				severity: "todo",
				items: todoNotifications.value,
				...SEVERITY_LABELS.todo,
			});
		}
		if (reminderNotifications.value.length > 0) {
			groups.push({
				severity: "reminder",
				items: reminderNotifications.value,
				...SEVERITY_LABELS.reminder,
			});
		}
		if (infoNotifications.value.length > 0) {
			groups.push({
				severity: "info",
				items: infoNotifications.value,
				...SEVERITY_LABELS.info,
			});
		}

		return groups;
	});

	// ─────────────────────────────────────────────────────────────────────────
	// API CALLS
	// ─────────────────────────────────────────────────────────────────────────

	const fetchNotifications = async () => {
		try {
			const res = await fetch("/api/notifications", {
				headers: getAuthHeaders(),
			});
			if (res.status === 401) {
				onAuthError?.();
				return;
			}
			if (res.ok) {
				notifications.value = (await res.json()) || [];
			}
		} catch (e) {
			console.error("Failed to fetch notifications", e);
		}
	};

	const fetchCriticalUnshown = async () => {
		try {
			const res = await fetch("/api/notifications/critical-unshown", {
				headers: getAuthHeaders(),
			});
			if (res.ok) {
				return (await res.json()) || [];
			}
		} catch (e) {
			console.error("Failed to fetch critical unshown notifications", e);
		}
		return [];
	};

	const dismissNotification = async (notification) => {
		const body = { alertKey: notification.alertKey };
		if (isManager && notification.workerId) {
			body.workerId = notification.workerId;
		}

		try {
			const res = await fetch("/api/notifications/dismiss", {
				method: "POST",
				headers: getAuthHeaders(),
				body: JSON.stringify(body),
			});
			if (res.status === 401) {
				onAuthError?.();
				return false;
			}
			if (!res.ok) {
				const errText = await res.text();
				console.error("Dismiss failed:", res.status, errText, "Body:", body);
				return false;
			}
			// Remove from local state immediately
			notifications.value = notifications.value.filter(
				(n) =>
					!(
						n.alertKey === notification.alertKey &&
						(!isManager || n.workerId === notification.workerId)
					),
			);
			return true;
		} catch (e) {
			console.error("Failed to dismiss notification", e);
		}
		return false;
	};

	const snoozeNotification = async (notification, minutes = 60) => {
		const body = { alertKey: notification.alertKey, snoozeMinutes: minutes };
		if (isManager && notification.workerId) {
			body.workerId = notification.workerId;
		}

		try {
			const res = await fetch("/api/notifications/snooze", {
				method: "POST",
				headers: getAuthHeaders(),
				body: JSON.stringify(body),
			});
			if (res.status === 401) {
				onAuthError?.();
				return false;
			}
			if (!res.ok) {
				const errText = await res.text();
				console.error("Snooze failed:", res.status, errText, "Body:", body);
				return false;
			}
			// Mark as snoozed in local state
			const idx = notifications.value.findIndex(
				(n) =>
					n.alertKey === notification.alertKey &&
					(!isManager || n.workerId === notification.workerId),
			);
			if (idx >= 0) {
				notifications.value[idx] = {
					...notifications.value[idx],
					status: "snoozed",
				};
			}
			return true;
		} catch (e) {
			console.error("Failed to snooze notification", e);
		}
		return false;
	};

	const markToastShown = async (notification) => {
		const body = { alertKey: notification.alertKey };
		if (isManager && notification.workerId) {
			body.workerId = notification.workerId;
		}

		try {
			const res = await fetch("/api/notifications/mark-toast-shown", {
				method: "POST",
				headers: getAuthHeaders(),
				body: JSON.stringify(body),
			});
			if (res.ok) {
				// Update local state
				const idx = notifications.value.findIndex(
					(n) =>
						n.alertKey === notification.alertKey &&
						(!isManager || n.workerId === notification.workerId),
				);
				if (idx >= 0) {
					notifications.value[idx] = {
						...notifications.value[idx],
						shownToast: true,
					};
				}
			}
		} catch (e) {
			console.error("Failed to mark toast shown", e);
		}
	};

	// ─────────────────────────────────────────────────────────────────────────
	// TOAST MANAGEMENT
	// ─────────────────────────────────────────────────────────────────────────

	const showNextToast = () => {
		if (toastQueue.value.length === 0) {
			currentToast.value = null;
			return;
		}

		currentToast.value = toastQueue.value.shift();

		// Mark as shown in backend
		markToastShown(currentToast.value);

		// Auto-dismiss after 8 seconds for non-critical, 15 for critical
		const duration = currentToast.value.severity === "critical" ? 15000 : 8000;
		if (toastTimeoutId) clearTimeout(toastTimeoutId);
		toastTimeoutId = setTimeout(() => {
			currentToast.value = null;
			showNextToast();
		}, duration);
	};

	const dismissToast = () => {
		if (toastTimeoutId) clearTimeout(toastTimeoutId);
		currentToast.value = null;
		showNextToast();
	};

	const checkForCriticalToasts = async () => {
		const unshown = await fetchCriticalUnshown();
		if (unshown.length > 0) {
			toastQueue.value.push(...unshown);
			if (!currentToast.value) {
				showNextToast();
			}
		}
	};

	// ─────────────────────────────────────────────────────────────────────────
	// HELPERS
	// ─────────────────────────────────────────────────────────────────────────

	const canDismiss = (notification) => {
		return DISMISSABLE_SEVERITIES.includes(notification.severity);
	};

	const canSnooze = (notification) => {
		return DISMISSABLE_SEVERITIES.includes(notification.severity);
	};

	const getSeverityInfo = (severity) => {
		return SEVERITY_LABELS[severity] || SEVERITY_LABELS.info;
	};

	const hasNotificationsForWorker = (workerId, severity = null) => {
		return notifications.value.some(
			(n) =>
				n.workerId === workerId &&
				n.status === "active" &&
				(severity === null || n.severity === severity),
		);
	};

	const hasBadTagsForWorker = (workerId) => {
		return notifications.value.some(
			(n) =>
				n.workerId === workerId &&
				n.status === "active" &&
				n.alertKey?.startsWith("bad_tags_"),
		);
	};

	const hasBadTagsForPLC = (workerId, plcName) => {
		if (!plcName) return false;
		const alertKey = "bad_tags_" + plcName;
		return notifications.value.some(
			(n) =>
				n.workerId === workerId &&
				n.status === "active" &&
				n.alertKey === alertKey,
		);
	};

	return {
		// State
		notifications,
		currentToast,
		toastQueue,

		// Computed
		criticalNotifications,
		alertNotifications,
		todoNotifications,
		reminderNotifications,
		infoNotifications,
		activeNotifications,
		totalActiveCount,
		hasCriticalOrAlert,
		groupedNotifications,

		// Actions
		fetchNotifications,
		fetchCriticalUnshown,
		dismissNotification,
		snoozeNotification,
		markToastShown,
		dismissToast,
		checkForCriticalToasts,

		// Helpers
		canDismiss,
		canSnooze,
		getSeverityInfo,
		hasNotificationsForWorker,
		hasBadTagsForWorker,
		hasBadTagsForPLC,
	};
}

// ─────────────────────────────────────────────────────────────────────────────
// UTILITY FUNCTIONS
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Format a timestamp for display
 */
export function formatNotificationTime(timestamp) {
	if (!timestamp) return "";
	const date = new Date(timestamp);
	const now = new Date();
	const diff = now.getTime() - date.getTime();

	if (diff < 60000) return "just now";
	if (diff < 3600000) return `${Math.floor(diff / 60000)}m ago`;
	if (diff < 86400000) return `${Math.floor(diff / 3600000)}h ago`;
	return date.toLocaleDateString();
}

/**
 * Get badge color class based on highest severity in notification list
 */
export function getBadgeClass(notifications) {
	if (!notifications || notifications.length === 0) return "";

	const hasCritical = notifications.some((n) => n.severity === "critical");
	const hasAlert = notifications.some((n) => n.severity === "alert");

	if (hasCritical) return "bg-red pulse";
	if (hasAlert) return "bg-red";
	return "bg-orange";
}
