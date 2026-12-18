import {
	isInteractiveTarget,
	selectedPlcTags,
	lastSelectedPlcTagIndex,
} from "./utils.js";

const { ref, computed, watch } = Vue;

export default {
	template: "#plc-editor-template",
	props: {
		plc: { type: Object, required: true },
		managed: { type: Boolean, default: false },
		liveStatus: { type: Object, default: () => ({}) },
	},
	emits: ["delete"],
	setup(props) {
		const dataTypes = [
			"Default",
			"Char",
			"Byte",
			"Short",
			"Word",
			"Long",
			"DWord",
			"Float",
			"Double",
			"String",
			"Boolean",
			"REAL",
			"INT",
			"DINT",
			"BOOL",
		];
		const tagSearch = ref("");
		const tagDisplayLimit = ref(100);
		const isModbusString = (address) => {
			if (!address) return false;
			// Matches a dot, followed by 1 or more digits, followed by H, h, L, or l at the very end
			return /\.\d+[HLhl]$/.test(address.trim());
		};
		const tagStatusSort = ref("none");

		const logixSlotPath = computed({
			get() {
				return props.plc.path ? props.plc.path.replace(/^1,/, "") : "";
			},
			set(val) {
				props.plc.path = val !== "" ? `1,${val}` : "";
			},
		});

		const getStatusClass = (plcName, tagAddress) => {
			const state = props.liveStatus[`${plcName}::${tagAddress}`];
			if (state === "good") return "status-good";
			if (state === "bad") return "status-bad";
			return "status-dot";
		};

		const badTagCount = computed(() => {
			let bad = 0;
			if (props.plc && props.plc.tags) {
				props.plc.tags.forEach((t) => {
					if (props.liveStatus[`${props.plc.name}::${t.address}`] === "bad")
						bad++;
				});
			}
			return bad;
		});

		const filteredTags = computed(() => {
			if (!props.plc || !props.plc.tags) return [];
			let tags = props.plc.tags;
			if (tagSearch.value) {
				const s = tagSearch.value.toLowerCase();
				tags = tags.filter(
					(t) =>
						(t.name && t.name.toLowerCase().includes(s)) ||
						(t.address && t.address.toLowerCase().includes(s)),
				);
			}
			if (tagStatusSort.value === "good") {
				tags.sort((a, b) =>
					props.liveStatus[`${props.plc.name}::${a.address}`] === "good"
						? -1
						: 1,
				);
			} else if (tagStatusSort.value === "bad") {
				tags.sort((a, b) =>
					props.liveStatus[`${props.plc.name}::${a.address}`] === "bad"
						? -1
						: 1,
				);
			}
			return tags;
		});
		const visibleTags = computed(() =>
			filteredTags.value.slice(0, tagDisplayLimit.value),
		);

		const toggleStatusSort = () => {
			if (tagStatusSort.value === "none") tagStatusSort.value = "bad";
			else if (tagStatusSort.value === "bad") tagStatusSort.value = "good";
			else tagStatusSort.value = "none";
		};

		const addTag = () => {
			if (!props.plc.tags) props.plc.tags = [];

			let defaultType = "";
			if (props.plc.type === "modbus_tcp") defaultType = "INT";
			else if (props.plc.type === "control_logix") defaultType = "Default";

			props.plc.tags.unshift({
				address: "NEW_TAG",
				enabled: true,
				dataType: defaultType,
				scanRateMs: 1000,
			});
		};

		const removeTag = (t) => {
			const idx = props.plc.tags.indexOf(t);
			if (idx > -1) props.plc.tags.splice(idx, 1);
			selectedPlcTags.value.delete(t);
		};

		const importCSV = (e) => {
			const reader = new FileReader();
			reader.onload = (ev) => {
				if (typeof ev.target?.result !== "string") return;
				if (!props.plc.tags) props.plc.tags = [];
				const lines = ev.target.result
					.split(/\r?\n/)
					.map((l) => l.trim())
					.filter(Boolean);
				const tags = props.plc.tags;
				const tagMap = new Map(tags.map((t) => [t.address, t]));

				lines.forEach((line) => {
					const columns = line.split(",");
					if (columns.length < 2) return;
					const name = columns[0].replace(/"/g, "").trim();
					const address = columns.slice(1).join(",").replace(/"/g, "").trim();
					if (!address) return;

					if (!tagMap.has(address)) {
						let defaultType = "";
						if (props.plc.type === "modbus_tcp") defaultType = "INT";
						else if (props.plc.type === "control_logix")
							defaultType = "Default";
						const newTag = {
							name: name || "",
							address,
							enabled: true,
							scanRateMs: 1000,
							dataType: defaultType,
						};
						tags.push(newTag);
						tagMap.set(address, newTag);
					}
				});
			};
			if (e.target.files[0]) reader.readAsText(e.target.files[0]);
			e.target.value = "";
		};

		const showPlcTagSelection = computed(() => selectedPlcTags.value.size > 0);
		const allVisiblePlcTagsSelected = computed(
			() =>
				visibleTags.value.length > 0 &&
				visibleTags.value.every((t) => selectedPlcTags.value.has(t)),
		);
		const someVisiblePlcTagsSelected = computed(
			() =>
				visibleTags.value.some((t) => selectedPlcTags.value.has(t)) &&
				!allVisiblePlcTagsSelected.value,
		);

		const toggleSelectAllVisiblePlcTags = (checked) => {
			if (checked)
				visibleTags.value.forEach((t) => selectedPlcTags.value.add(t));
			else visibleTags.value.forEach((t) => selectedPlcTags.value.delete(t));
		};
		const togglePlcTagSelection = (tag, checked) => {
			checked
				? selectedPlcTags.value.add(tag)
				: selectedPlcTags.value.delete(tag);
		};

		const onPlcTagRowClick = (tag, index, event) => {
			if (isInteractiveTarget(event.target)) return;
			if (
				event.target.type === "checkbox" &&
				event.target.closest("td") &&
				event.target.closest("td").classList.contains("select-col")
			) {
				lastSelectedPlcTagIndex.value = index;
				return;
			}
			if (event.shiftKey && lastSelectedPlcTagIndex.value !== -1) {
				const start = Math.min(lastSelectedPlcTagIndex.value, index);
				const end = Math.max(lastSelectedPlcTagIndex.value, index);
				const targetState = selectedPlcTags.value.has(
					visibleTags.value[lastSelectedPlcTagIndex.value],
				);
				for (let i = start; i <= end; i++) {
					if (targetState) selectedPlcTags.value.add(visibleTags.value[i]);
					else selectedPlcTags.value.delete(visibleTags.value[i]);
				}
			} else {
				if (selectedPlcTags.value.has(tag)) selectedPlcTags.value.delete(tag);
				else selectedPlcTags.value.add(tag);
				lastSelectedPlcTagIndex.value = index;
			}
			if (event.shiftKey) window.getSelection()?.removeAllRanges();
		};

		const bulkUpdatePlcTags = (field, event) => {
			if (selectedPlcTags.value.size === 0) return;
			const target = event.target;
			let val =
				target.type === "checkbox"
					? target.checked
					: parseInt(target.value, 10);
			if (target.type === "number" && isNaN(val)) return;
			selectedPlcTags.value.forEach((tag) => {
				tag[field] = val;
			});
			if (target.type === "number") {
				target.value = "";
				target.blur();
			}
		};

		const deleteSelectedPlcTags = () => {
			if (selectedPlcTags.value.size === 0) return;
			if (!confirm(`Delete ${selectedPlcTags.value.size} selected tags?`))
				return;
			props.plc.tags = props.plc.tags.filter(
				(t) => !selectedPlcTags.value.has(t),
			);
			selectedPlcTags.value.clear();
			lastSelectedPlcTagIndex.value = -1;
		};

		watch([tagSearch, tagStatusSort, tagDisplayLimit], () => {
			lastSelectedPlcTagIndex.value = -1;
		});

		watch(
			() => [props.plc, props.plc?.type],
			([newPlc, newType], oldValues) => {
				if (!newPlc || props.managed) return;

				const [oldPlc, oldType] = oldValues || [];
				const isDifferentPLC = newPlc !== oldPlc;

				// Enforce 44818 for Allen-Bradley automatically
				if (newType === "control_logix") {
					newPlc.port = 44818;
				} else {
					if (isDifferentPLC) {
						if (!newPlc.port || newPlc.port === 0) {
							if (newType === "modbus_tcp") newPlc.port = 502;
							if (newType === "siemens_s7") newPlc.port = 102;
						}
					} else if (newType !== oldType) {
						if (newType === "modbus_tcp") newPlc.port = 502;
						if (newType === "siemens_s7") newPlc.port = 102;
					}
				}
			},
			{ immediate: true },
		);

		return {
			dataTypes,
			tagSearch,
			tagDisplayLimit,
			tagStatusSort,
			selectedPlcTags,
			logixSlotPath,
			getStatusClass,
			badTagCount,
			filteredTags,
			visibleTags,
			toggleStatusSort,
			addTag,
			removeTag,
			importCSV,
			showPlcTagSelection,
			allVisiblePlcTagsSelected,
			someVisiblePlcTagsSelected,
			toggleSelectAllVisiblePlcTags,
			togglePlcTagSelection,
			onPlcTagRowClick,
			bulkUpdatePlcTags,
			deleteSelectedPlcTags,
			isModbusString,
		};
	},
};
