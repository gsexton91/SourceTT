// shared/static/js/globals.d.ts

declare const Vue: {
    createApp: any;
    ref: any;
    computed: any;
    watch: any;
    onMounted: any;
    shallowRef: any;
};

interface Window {
    __APP_MODE__: string;
    __MANAGED_MODE__: boolean;
    __WORKER_NAME__: string;
}