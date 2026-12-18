const { createApp } = Vue;

import managerSetup from "./manager.js";
import workerSetup from "./worker.js";
import PlcEditor from "./plc-editor.js";
import AgentEditor from "./agent-editor.js";

const currentAppMode = window.__APP_MODE__ || "worker";

const app = createApp({
	setup() {
		if (currentAppMode === "manager") {
			return managerSetup();
		} else {
			return workerSetup();
		}
	},
});

app.component("plc-editor", PlcEditor);
app.component("agent-editor", AgentEditor);

app.mount("#app");
