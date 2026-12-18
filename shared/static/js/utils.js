const { ref } = Vue;

export const selectedPlcTags = ref(new Set());
export const selectedMappings = ref(new Set());
export const lastSelectedPlcTagIndex = ref(-1);
export const lastSelectedMappingIndex = ref(-1);
export const lastBrowserSelection = ref({
	plcName: null,
	index: -1,
	isMapped: false,
});
export const editingMappingId = ref(null);

export const clearSelections = () => {
	selectedMappings.value.clear();
	lastSelectedMappingIndex.value = -1;
	lastBrowserSelection.value = { plcName: null, index: -1, isMapped: false };
	editingMappingId.value = null;
	selectedPlcTags.value.clear();
	lastSelectedPlcTagIndex.value = -1;
};

export const normalizeConfig = (rawCfg) => {
	const cfg = JSON.parse(JSON.stringify(rawCfg || { plcs: [], agents: [] }));
	if (!cfg.plcs) cfg.plcs = [];
	if (!cfg.agents) cfg.agents = [];

	cfg.plcs.forEach((p) => {
		p.enabled = !!p.enabled;
		p.name = p.name || "";
		p.host = p.host || "";
		p.port = Number(p.port) || 0;
		p.type = p.type || "control_logix";
		p.path = p.path || "";
		p.rack = Number(p.rack) || 0;
		p.slot = Number(p.slot) || 0;
		p.connectionType = Number(p.connectionType) || 0;
		p.useMasterRate = !!p.useMasterRate;
		p.masterRateMs = Number(p.masterRateMs) || 1000;
		p.useLargeForwardOpen = !!p.useLargeForwardOpen;
		if (!p.tags) p.tags = [];
		p.tags.forEach((t) => {
			t.enabled = t.enabled !== false;
			t.name = t.name || "";
			t.address = t.address || "";
			t.dataType = t.dataType || "";
			t.scanRateMs = Number(t.scanRateMs) || 1000;
		});
	});

	cfg.agents.forEach((a) => {
		a.enabled = !!a.enabled;
		a.name = a.name || "";
		a.host = a.host || "";
		a.port = Number(a.port) || 1883;
		a.qos = Number(a.qos) || 0;
		a.clientId = a.clientId || "";
		a.useTLS = !!a.useTLS;
		a.validateCert = !!a.validateCert;
		a.user = a.user || "";
		a.pass = a.pass || "";
		a.topicFormat = a.topicFormat || "";
		a.publishMode = a.publishMode || "raw";
		a.storeAndForward = !!a.storeAndForward;
		if (!a.mappings) a.mappings = [];
		a.mappings.forEach((m) => {
			m.enabled = m.enabled !== false;
			m.plcName = m.plcName || "";
			m.address = m.address || "";
			m.topic = m.topic || "";
			m.pubIntervalMs = Number(m.pubIntervalMs) || 1000;
			m.onChangeOnly = !!m.onChangeOnly;
			m.customTopic = !!m.customTopic;
		});
	});

	return JSON.parse(JSON.stringify(cfg));
};

export const isConfigChanged = (currentConfig, baselineConfigStr) => {
	return JSON.stringify(currentConfig) !== baselineConfigStr;
};

export const generateClientId = () =>
	`tag-publisher-${Math.random().toString(16).slice(2, 8)}`;

export const isInteractiveTarget = (target) =>
	!!target.closest(
		'input:not([type="checkbox"]), select, button, textarea, label, a, .client-id-display',
	);

export const getConfigValidationErrors = (cfg) => {
	const errors = [];
	if (!cfg?.plcs || !cfg?.agents) return errors;

	cfg.plcs.forEach((p) => {
		if (!p.name) errors.push("A PLC is missing a name");
	});

	cfg.agents.forEach((a) => {
		if (!a.name) errors.push("An MQTT Broker is missing a name");
		if (
			a.publishMode !== "json-vtq2" &&
			(!a.topicFormat ||
				(!a.topicFormat.includes("$TAGNAME") &&
					!a.topicFormat.includes("$TAGADDRESS")))
		) {
			errors.push(
				`Agent '${a.name}' Topic Format must contain $TAGNAME or $TAGADDRESS to ensure uniqueness in Single Tag mode.`,
			);
		}

		const topics = new Set();
		const dupes = new Set();
		const invalidTopics = new Set();

		(a.mappings || []).forEach((m) => {
			const t = m.topic || "";

			if (topics.has(t)) dupes.add(t);
			topics.add(t);

			if ((m.pubIntervalMs || 0) < 500)
				invalidTopics.add(`Pub interval < 500ms for ${m.plcName}:${m.address}`);

			if (!t.trim()) invalidTopics.add("Empty topic");
			else if (t.includes("+") || t.includes("#"))
				invalidTopics.add(`Wildcards (+, #) in '${t}'`);
			else if (t.includes("\u0000")) invalidTopics.add(`Null chars in '${t}'`);
			else if (t.startsWith("/")) invalidTopics.add(`Leading slash in '${t}'`);
			else if (t.endsWith("/")) invalidTopics.add(`Trailing slash in '${t}'`);
			else if (t.includes("//"))
				invalidTopics.add(`Empty levels (//) in '${t}'`);
			else if (t.length > 255) invalidTopics.add("Topic exceeds 255 chars");
		});

		if (a.publishMode !== "json-vtq2" && dupes.size > 0) {
			errors.push(
				`Agent '${a.name}' has duplicate topics: ${Array.from(dupes).slice(0, 3).join(", ")}${dupes.size > 3 ? "..." : ""}`,
			);
		}
		if (invalidTopics.size > 0) {
			errors.push(
				`Agent '${a.name}' has invalid topics: ${Array.from(invalidTopics).slice(0, 3).join(", ")}${invalidTopics.size > 3 ? "..." : ""}`,
			);
		}
	});

	return errors;
};

export const createDirtyStateUpdater = ({
	getCurrentConfig,
	getBaseline,
	setDirty,
	delayMs = 800,
}) => {
	let timeoutId = null;
	return () => {
		if (timeoutId) clearTimeout(timeoutId);
		timeoutId = setTimeout(() => {
			setDirty(isConfigChanged(getCurrentConfig(), getBaseline()));
		}, delayMs);
	};
};

export const createDefaultPLC = () => ({
	name: "New_PLC",
	enabled: false,
	type: "control_logix",
	host: "10.0.0.1",
	port: 0,
	path: "1,0",
	rack: 0,
	slot: 0,
	connectionType: 0,
	tags: [],
	useMasterRate: false,
	masterRateMs: 1000,
});

export const createDefaultAgent = (clientId = generateClientId()) => ({
	name: "New_Agent",
	host: "127.0.0.1",
	port: 8883,
	topicFormat: "PLC/$PLCNAME/$TAGNAME",
	clientId,
	qos: 0,
	publishMode: "raw",
	storeAndForward: false,
	user: "",
	pass: "",
	useTLS: true,
	validateCert: false,
	mappings: [],
	enabled: false,
});

export const triggerFileDownload = (blob, filename) => {
	const url = URL.createObjectURL(blob);
	const a = document.createElement("a");
	a.href = url;
	a.download = filename;
	document.body.appendChild(a);
	a.click();
	a.remove();
	URL.revokeObjectURL(url);
};

export const exportConfigJsonFile = ({ cfg, filePrefix }) => {
	const jsonStr = JSON.stringify(cfg, null, 2);
	const blob = new Blob([jsonStr], { type: "application/json" });
	const timestamp = new Date().toISOString().slice(0, 10);
	triggerFileDownload(blob, `${filePrefix}-config-${timestamp}.json`);
};

export const importConfigFromFile = async (file) => {
	if (!file) throw new Error("No file selected");

	let text;
	if (file.name.endsWith(".gz")) {
		const ds = file.stream().pipeThrough(new DecompressionStream("gzip"));
		text = await new Response(ds).text();
	} else {
		text = await file.text();
	}

	const importedObj = JSON.parse(text);
	return normalizeConfig(importedObj);
};

export const removeDuplicateTagsAndMappings = (cfg) => {
	let removedTags = 0;
	let removedMappings = 0;

	(cfg.plcs || []).forEach((plc) => {
		if (!plc.tags) return;
		const unique = [];
		const seen = new Set();
		plc.tags.forEach((t) => {
			if (!seen.has(t.address)) {
				seen.add(t.address);
				unique.push(t);
			} else removedTags++;
		});
		plc.tags = unique;
	});

	(cfg.agents || []).forEach((agent) => {
		if (!agent.mappings) return;
		const unique = [];
		const seen = new Set();
		agent.mappings.forEach((m) => {
			const key = `${m.plcName}::${m.address}`;
			if (!seen.has(key)) {
				seen.add(key);
				unique.push(m);
			} else removedMappings++;
		});
		agent.mappings = unique;
	});

	return { removedTags, removedMappings };
};

export const openTextInNewTab = (text) => {
	const blob = new Blob([text], { type: "text/plain" });
	const url = URL.createObjectURL(blob);
	window.open(url, "_blank");
};
