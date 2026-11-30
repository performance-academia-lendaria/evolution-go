/**
 * Instances Store
 * Manages instances state using Zustand
 */

import { create } from 'zustand';
import type { Instance } from '@/types/instance';
import * as instancesApi from '@/services/api/instances';

interface InstancesStore {
  instances: Instance[];
  isLoading: boolean;
  error: string | null;

  // Actions
  fetchInstances: (options?: { background?: boolean }) => Promise<void>;
  addInstance: (instance: Instance) => void;
  updateInstance: (instanceName: string, updates: Partial<Instance>) => void;
  removeInstance: (instanceId: string) => void;
  setLoading: (isLoading: boolean) => void;
  setError: (error: string | null) => void;
  clearError: () => void;
}

let nextFetch = 0;
let lastApplied = 0;
let foregroundFetch = 0;

const useInstancesStore = create<InstancesStore>()((set) => ({
  instances: [],
  isLoading: false,
  error: null,

  // Fetch all instances from API
  fetchInstances: async ({ background = false } = {}) => {
    const fetchId = ++nextFetch;
    if (!background) {
      foregroundFetch = fetchId;
      set({ isLoading: true, error: null });
    }
    try {
      const instances = await instancesApi.fetchInstances();
      if (fetchId > lastApplied) {
        lastApplied = fetchId;
        set({ instances });
      }
    } catch (error) {
      console.error('Failed to fetch instances:', error);
      if (fetchId > lastApplied) {
        set({ error: error instanceof Error ? error.message : 'Erro ao buscar instâncias' });
      }
    } finally {
      if (foregroundFetch === fetchId) set({ isLoading: false });
    }
  },

  // Add a new instance to the store
  addInstance: (instance: Instance) => {
    lastApplied = ++nextFetch;
    set((state) => ({
      instances: [...state.instances, instance],
    }));
  },

  // Update an existing instance
  updateInstance: (instanceName: string, updates: Partial<Instance>) => {
    lastApplied = ++nextFetch;
    set((state) => ({
      instances: state.instances.map((instance) =>
        instance.instanceName === instanceName
          ? { ...instance, ...updates }
          : instance
      ),
    }));
  },

  // Remove an instance from the store
  removeInstance: (instanceId: string) => {
    lastApplied = ++nextFetch;
    set((state) => ({
      instances: state.instances.filter(
        (instance) => instance.id !== instanceId
      ),
    }));
  },

  // Set loading state
  setLoading: (isLoading: boolean) => {
    set({ isLoading });
  },

  // Set error message
  setError: (error: string | null) => {
    set({ error });
  },

  // Clear error
  clearError: () => {
    set({ error: null });
  },
}));

export default useInstancesStore;
