import {
	isInteractiveTarget,
	selectedMappings,
	lastSelectedMappingIndex,
	lastBrowserSelection,
	editingMappingId,
} from "./utils.js";

const { ref, computed, watch } = Vue;

export default {
	template: "#agent-editor-template",
	props: {
		agent: { type: Object, required: true },
		managed: { type: Boolean, default: false },
		plcs: { type: Array, default: () => [] },
		queueSizeMb: { type: Number, default: 0 },
		maxQueueMb: { type: Number, default: 0 },
	},
	emits: ["delete"],
	setup(props) {
		const mappingSearch = ref("");
		const mappingDisplayLimit = ref(100);
		const tagBrowserSearch = ref("");
		const editingClientId = ref(false);
		const expandedTree = ref({});
		const tagBrowserLimits = ref({});
		const plcMap = computed(() => {
			const map = new Map();
			props.plcs.forEach((plc) => map.set(plc.name, plc));
			return map;
		});
		const tagMap = computed(() => {
			const map = new Map();
			props.plcs.forEach((plc) => {
				(plc.tags || []).forEach((tag) => {
					map.set(`${plc.name}::${tag.address}`, tag);
				});
			});
			return map;
		});
		const queuePercentFull = computed(() => {
			if (props.maxQueueMb > 0)
				return Math.min(
					100,
					(props.queueSizeMb / props.maxQueueMb) * 100,
				).toFixed(1);
			return 0;
		});

		const filteredMappings = computed(() => {
			if (!props.agent.mappings) return [];
			let mappings = props.agent.mappings;
			if (mappingSearch.value) {
				const s = mappingSearch.value.toLowerCase();
				mappings = mappings.filter(
					(m) =>
						(m.plcName && m.plcName.toLowerCase().includes(s)) ||
						(m.address && m.address.toLowerCase().includes(s)) ||
						(m.topic && m.topic.toLowerCase().includes(s)),
				);
			}
			return mappings;
		});
		const visibleMappings = computed(() =>
			filteredMappings.value.slice(0, mappingDisplayLimit.value),
		);

		const mappedTagSet = computed(() => {
			const set = new Set();
			if (props.agent && props.agent.mappings) {
				props.agent.mappings.forEach((m) =>
					set.add(m.plcName + "::" + m.address),
				);
			}
			return set;
		});

		const toggleTree = (idx) => {
			expandedTree.value[idx] = !expandedTree.value[idx];
		};

		const getFilteredPlcTagsForBrowser = (plc) => {
			if (!plc || !plc.tags) return [];
			const s = tagBrowserSearch.value.toLowerCase();
			if (!s) return plc.tags;
			return plc.tags.filter(
				(t) =>
					(t.name && t.name.toLowerCase().includes(s)) ||
					(t.address && t.address.toLowerCase().includes(s)),
			);
		};

		const getTagBrowserLimit = (plcName) =>
			tagBrowserLimits.value[plcName] || 100;

		const isPlcFullyMapped = (plc) => {
			const tags = getFilteredPlcTagsForBrowser(plc);
			if (tags.length === 0) return false;
			return tags.every((t) =>
				mappedTagSet.value.has(plc.name + "::" + t.address),
			);
		};
		const isPlcPartiallyMapped = (plc) => {
			const tags = getFilteredPlcTagsForBrowser(plc);
			if (tags.length === 0) return false;
			const mappedCount = tags.filter((t) =>
				mappedTagSet.value.has(plc.name + "::" + t.address),
			).length;
			return mappedCount > 0 && mappedCount < tags.length;
		};

		const generateTopic = (plcName, address) => {
			const tag = tagMap.value.get(`${plcName}::${address}`);
			const plc = plcMap.value.get(plcName);
			const tagName = tag?.name || address;
			let format = props.agent.topicFormat || "PLC/$PLCNAME/$TAGNAME";
			return format
				.replace(/\$PLCNAME/g, plcName)
				.replace(/\$PLCADDRESS/g, plc?.host || "")
				.replace(/\$TAGNAME/g, tagName)
				.replace(/\$TAGADDRESS/g, address);
		};

		const toggleTagMapping = (plcName, addr, isChecked) => {
			if (isChecked) {
				const isMapped = props.agent.mappings.some(
					(m) => m.plcName === plcName && m.address === addr,
				);
				if (!isMapped) {
					props.agent.mappings.push({
						enabled: true,
						plcName,
						address: addr,
						topic: generateTopic(plcName, addr),
						customTopic: false,
						pubIntervalMs: 1000,
						onChangeOnly: true,
					});
				}
			} else {
				props.agent.mappings = props.agent.mappings.filter(
					(m) => !(m.plcName === plcName && m.address === addr),
				);
				selectedMappings.value.forEach((m) => {
					if (m.plcName === plcName && m.address === addr)
						selectedMappings.value.delete(m);
				});
			}
		};

		const togglePlcMappings = (plc, isChecked) => {
			if (!plc.tags) return;
			if (isChecked) {
				const existingMappings = new Set(
					props.agent.mappings
						.filter((m) => m.plcName === plc.name)
						.map((m) => m.address),
				);
				const newMappings = plc.tags
					.filter((t) => !existingMappings.has(t.address))
					.map((t) => {
						existingMappings.add(t.address);
						return {
							enabled: true,
							plcName: plc.name,
							address: t.address,
							topic: generateTopic(plc.name, t.address),
							customTopic: false,
							pubIntervalMs: 1000,
							onChangeOnly: true,
						};
					});
				props.agent.mappings.push(...newMappings);
			} else {
				props.agent.mappings = props.agent.mappings.filter(
					(m) => m.plcName !== plc.name,
				);
				selectedMappings.value.forEach((m) => {
					if (m.plcName === plc.name) selectedMappings.value.delete(m);
				});
			}
		};

		const onBrowserTagClick = (plc, tag, index, event) => {
			const isCurrentlyMapped = mappedTagSet.value.has(
				`${plc.name}::${tag.address}`,
			);
			if (event.target.tagName === "INPUT") event.preventDefault();
			const targetState = !isCurrentlyMapped;

			if (
				event.shiftKey &&
				lastBrowserSelection.value.plcName === plc.name &&
				lastBrowserSelection.value.index !== -1
			) {
				const start = Math.min(lastBrowserSelection.value.index, index);
				const end = Math.max(lastBrowserSelection.value.index, index);
				const tagsList = getFilteredPlcTagsForBrowser(plc).slice(
					0,
					getTagBrowserLimit(plc.name),
				);
				for (let i = start; i <= end; i++) {
					const t = tagsList[i];
					const isMapped = props.agent.mappings.some(
						(m) => m.plcName === plc.name && m.address === t.address,
					);
					if (lastBrowserSelection.value.isMapped && !isMapped)
						toggleTagMapping(plc.name, t.address, true);
					else if (!lastBrowserSelection.value.isMapped && isMapped)
						toggleTagMapping(plc.name, t.address, false);
				}
			} else {
				toggleTagMapping(plc.name, tag.address, targetState);
				lastBrowserSelection.value = {
					plcName: plc.name,
					index,
					isMapped: targetState,
				};
			}
			if (event.shiftKey) window.getSelection()?.removeAllRanges();
		};

		const getTagDisplayName = (plcName, address) => {
			const tag = tagMap.value.get(`${plcName}::${address}`);
			return tag && tag.name ? tag.name : address;
		};

		const startEditingTopic = (m) => {
			editingMappingId.value = m.plcName + m.address;
		};
		const stopEditingTopic = (m) => {
			editingMappingId.value = null;
			const expectedDefault = generateTopic(m.plcName, m.address);
			m.customTopic = m.topic !== expectedDefault;
		};
		const applyTopicFormat = () => {
			if (!props.agent.mappings) return;
			props.agent.mappings.forEach((m) => {
				if (!m.customTopic) m.topic = generateTopic(m.plcName, m.address);
			});
		};
		const clampPubInterval = (m) => {
			m.pubIntervalMs = Math.max(500, m.pubIntervalMs || 0);
		};

		const showMappingSelection = computed(
			() => selectedMappings.value.size > 0,
		);
		const allVisibleMappingsSelected = computed(
			() =>
				visibleMappings.value.length > 0 &&
				visibleMappings.value.every((m) => selectedMappings.value.has(m)),
		);
		const someVisibleMappingsSelected = computed(
			() =>
				visibleMappings.value.some((m) => selectedMappings.value.has(m)) &&
				!allVisibleMappingsSelected.value,
		);

		const toggleSelectAllVisibleMappings = (checked) => {
			if (checked)
				visibleMappings.value.forEach((m) => selectedMappings.value.add(m));
			else
				visibleMappings.value.forEach((m) => selectedMappings.value.delete(m));
		};
		const toggleMappingSelection = (mapping, checked) => {
			checked
				? selectedMappings.value.add(mapping)
				: selectedMappings.value.delete(mapping);
		};

		const onMappingRowClick = (mapping, index, event) => {
			if (isInteractiveTarget(event.target)) return;
			if (
				event.target.type === "checkbox" &&
				event.target.closest("td") &&
				event.target.closest("td").classList.contains("select-col")
			) {
				lastSelectedMappingIndex.value = index;
				return;
			}
			if (event.shiftKey && lastSelectedMappingIndex.value !== -1) {
				const start = Math.min(lastSelectedMappingIndex.value, index);
				const end = Math.max(lastSelectedMappingIndex.value, index);
				const targetState = selectedMappings.value.has(
					visibleMappings.value[lastSelectedMappingIndex.value],
				);
				for (let i = start; i <= end; i++) {
					if (targetState) selectedMappings.value.add(visibleMappings.value[i]);
					else selectedMappings.value.delete(visibleMappings.value[i]);
				}
			} else {
				if (selectedMappings.value.has(mapping))
					selectedMappings.value.delete(mapping);
				else selectedMappings.value.add(mapping);
				lastSelectedMappingIndex.value = index;
			}
			if (event.shiftKey) window.getSelection()?.removeAllRanges();
		};

		const bulkUpdateMappings = (field, event) => {
			if (selectedMappings.value.size === 0) return;
			const target = event.target;
			let val =
				target.type === "checkbox"
					? target.checked
					: parseInt(target.value, 10);
			if (target.type === "number" && isNaN(val)) return;
			if (field === "pubIntervalMs" && typeof val === "number") {
				if (val < 500) val = 500;
			}
			selectedMappings.value.forEach((mapping) => {
				mapping[field] = val;
			});
			if (target.type === "number") {
				target.value = "";
				target.blur();
			}
		};

		const deleteSelectedMappings = () => {
			if (selectedMappings.value.size === 0) return;
			if (!confirm(`Delete ${selectedMappings.value.size} selected mappings?`))
				return;
			props.agent.mappings = props.agent.mappings.filter(
				(m) => !selectedMappings.value.has(m),
			);
			selectedMappings.value.clear();
			lastSelectedMappingIndex.value = -1;
		};

		const removeMapping = (m) => {
			const idx = props.agent.mappings.indexOf(m);
			if (idx > -1) props.agent.mappings.splice(idx, 1);
			selectedMappings.value.delete(m);
		};

		watch([mappingSearch, mappingDisplayLimit], () => {
			lastSelectedMappingIndex.value = -1;
		});

		watch(tagBrowserSearch, (val) => {
			tagBrowserLimits.value = {};
			lastBrowserSelection.value = {
				plcName: null,
				index: -1,
				isMapped: false,
			};
			if (val)
				props.plcs.forEach((_, i) => {
					expandedTree.value[i] = true;
				});
		});

		return {
			mappingSearch,
			mappingDisplayLimit,
			tagBrowserSearch,
			editingClientId,
			editingMappingId,
			expandedTree,
			selectedMappings,
			queuePercentFull,
			filteredMappings,
			visibleMappings,
			mappedTagSet,
			toggleTree,
			getFilteredPlcTagsForBrowser,
			getTagBrowserLimit,
			isPlcFullyMapped,
			isPlcPartiallyMapped,
			togglePlcMappings,
			onBrowserTagClick,
			getTagDisplayName,
			startEditingTopic,
			stopEditingTopic,
			applyTopicFormat,
			clampPubInterval,
			showMappingSelection,
			allVisibleMappingsSelected,
			someVisibleMappingsSelected,
			toggleSelectAllVisibleMappings,
			toggleMappingSelection,
			onMappingRowClick,
			bulkUpdateMappings,
			deleteSelectedMappings,
			removeMapping,
		};
	},
};
