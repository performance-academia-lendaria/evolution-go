import { create } from 'zustand';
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

const receiptPrefix = 'evolution-instance-deletion:';

function receiptKey(receipt: PendingDeletion) {
  return `${receiptPrefix}${encodeURIComponent(receipt.apiUrl)}:${encodeURIComponent(receipt.instanceId)}`;
}

function parseReceipt(value: string | null): PendingDeletion | undefined {
  if (value === null) return;
  try {
    const entry = JSON.parse(value) as Partial<PendingDeletion> | null;
    if (typeof entry?.apiUrl === 'string' && typeof entry.instanceId === 'string' &&
        typeof entry.instanceName === 'string' && typeof entry.operationId === 'string') {
      return { apiUrl: entry.apiUrl, instanceId: entry.instanceId, instanceName: entry.instanceName, operationId: entry.operationId };
    }
  } catch {
    return;
  }
}

function readPendingDeletions(): PendingDeletion[] {
  try {
    const receipts: PendingDeletion[] = [];
    for (const key of Object.keys(localStorage)) {
      if (!key.startsWith(receiptPrefix)) continue;
      const receipt = parseReceipt(localStorage.getItem(key));
      if (receipt && receiptKey(receipt) === key) receipts.push(receipt);
    }
    return receipts;
  } catch {
    return [];
  }
}

const useInstanceDeletionStore = create<InstanceDeletionStore>()((set, get) => ({
  pending: readPendingDeletions(),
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
      const key = receiptKey(receipt);
      try {
        localStorage.setItem(key, JSON.stringify(receipt));
      } catch {
        // Keep the receipt in memory when browser storage is unavailable.
      }
      set(({ pending }) => ({
        pending: [...pending.filter((item) => receiptKey(item) !== key), receipt],
      }));
    }
    return result.status;
  },
  checkDeletion: async (receipt) => {
    const auth = useAuthStore.getState();
    if (receipt.apiUrl !== auth.apiUrl) throw new Error('O recibo pertence a outro servidor.');

    const status = await checkInstanceDeletion(receipt.instanceId, receipt.operationId, auth);
    if (status === 'completed') {
      const key = receiptKey(receipt);
      try {
        if (parseReceipt(localStorage.getItem(key))?.operationId === receipt.operationId) localStorage.removeItem(key);
      } catch {
        // The same in-memory entry can still be removed.
      }
      set(({ pending }) => ({
        pending: pending.filter((item) => receiptKey(item) !== key || item.operationId !== receipt.operationId),
      }));
    }
    return status;
  },
}));

if (typeof window !== 'undefined') {
  window.addEventListener('storage', (event) => {
    if (event.storageArea !== localStorage) return;
    if (event.key === null) {
      useInstanceDeletionStore.setState({ pending: readPendingDeletions() });
      return;
    }
    if (!event.key.startsWith(receiptPrefix)) return;
    const key = event.key;
    const receipt = parseReceipt(event.newValue);
    useInstanceDeletionStore.setState(({ pending }) => {
      const remaining = pending.filter((item) => receiptKey(item) !== key);
      return { pending: receipt && receiptKey(receipt) === key ? [...remaining, receipt] : remaining };
    });
  });
}

export default useInstanceDeletionStore;
