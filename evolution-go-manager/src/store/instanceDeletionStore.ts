import { create } from 'zustand';
import { createJSONStorage, persist } from 'zustand/middleware';
import { checkInstanceDeletion, deleteInstance } from '@/services/api/instances';
import useAuthStore from '@/store/authStore';
import type { Instance } from '@/types/instance';

export interface PendingDeletion {
  apiUrl: string;
  instanceId: string;
  instanceName: string;
  operationId: string;
}

interface InstanceDeletionStore {
  pending: PendingDeletion[];
  requestDeletion: (instance: Pick<Instance, 'id' | 'instanceName'>) => Promise<'pending' | 'completed'>;
  checkDeletion: (receipt: PendingDeletion) => Promise<'pending' | 'completed'>;
}

const useInstanceDeletionStore = create<InstanceDeletionStore>()(persist((set, get) => ({
  pending: [],
  requestDeletion: async (instance) => {
    const auth = useAuthStore.getState();
    if (get().pending.some((receipt) => receipt.apiUrl === auth.apiUrl && receipt.instanceId === instance.id)) {
      return 'pending';
    }
    const result = await deleteInstance(instance.id, auth);
    if (result.status === 'pending') {
      const receipt = {
        apiUrl: auth.apiUrl,
        instanceId: instance.id,
        instanceName: instance.instanceName,
        operationId: result.operationId,
      };
      set(({ pending }) => ({
        pending: [...pending.filter((item) => item.apiUrl !== receipt.apiUrl || item.instanceId !== receipt.instanceId), receipt],
      }));
    }
    return result.status;
  },
  checkDeletion: async (receipt) => {
    const auth = useAuthStore.getState();
    if (receipt.apiUrl !== auth.apiUrl) throw new Error('O recibo pertence a outro servidor.');

    const status = await checkInstanceDeletion(receipt.instanceId, receipt.operationId, auth);
    if (status === 'completed') {
      set(({ pending }) => ({
        pending: pending.filter((item) => item.apiUrl !== receipt.apiUrl ||
          item.instanceId !== receipt.instanceId || item.operationId !== receipt.operationId),
      }));
    }
    return status;
  },
}), {
  name: 'evolution-instance-deletions',
  storage: createJSONStorage(() => sessionStorage),
  partialize: ({ pending }) => ({ pending }),
}));

export default useInstanceDeletionStore;
