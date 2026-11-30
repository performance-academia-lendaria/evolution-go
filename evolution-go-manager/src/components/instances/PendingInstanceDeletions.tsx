import { useState } from 'react';
import { Button } from '@evoapi/design-system';
import { toast } from 'sonner';
import useInstanceDeletionStore, { type PendingDeletion } from '@/store/instanceDeletionStore';

export default function PendingInstanceDeletions({ receipts, onCompleted }: {
  receipts: PendingDeletion[];
  onCompleted: (instanceId: string) => void;
}) {
  const checkDeletion = useInstanceDeletionStore((state) => state.checkDeletion);
  const [checking, setChecking] = useState<string>();

  const check = async (receipt: PendingDeletion) => {
    setChecking(receipt.instanceId);
    try {
      const status = await checkDeletion(receipt);
      if (status === 'pending') {
        toast.info('O aparelho ainda está sendo desvinculado.');
        return;
      }
      onCompleted(receipt.instanceId);
      toast.success(`Instância ${receipt.instanceName} removida com sucesso!`);
    } catch (error) {
      const message = (error as { message?: string } | null)?.message;
      toast.error(message || 'Não foi possível consultar a desvinculação.');
    } finally {
      setChecking(undefined);
    }
  };

  if (!receipts.length) return null;

  return (
    <ul className="mb-4 space-y-2" aria-label="Exclusões pendentes">
      {receipts.map((receipt) => (
        <li key={receipt.instanceId} className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-sidebar-border bg-sidebar p-3">
          <div>
            <p className="text-sm font-medium">{receipt.instanceName}</p>
            <p className="text-sm text-muted-foreground">Desvinculação pendente</p>
          </div>
          <Button variant="outline" size="sm" disabled={checking !== undefined} onClick={() => check(receipt)}>
            {checking === receipt.instanceId ? 'Verificando...' : 'Verificar desvinculação'}
          </Button>
        </li>
      ))}
    </ul>
  );
}
