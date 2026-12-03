import { useState } from 'react';
import { Button } from '@evoapi/design-system';
import { toast } from 'sonner';
import useInstanceDeletionStore, { type PendingDeletion } from '@/store/instanceDeletionStore';

export default function PendingInstanceDeletions({ receipts, onCompleted }: {
  receipts: PendingDeletion[];
  onCompleted: (instanceId: string) => void;
}) {
  const checkDeletion = useInstanceDeletionStore((state) => state.checkDeletion);
  const dismissUnconfirmedDeletion = useInstanceDeletionStore((state) => state.dismissUnconfirmedDeletion);
  const [checking, setChecking] = useState<string>();

  const check = async (receipt: PendingDeletion) => {
    setChecking(receipt.instanceId);
    try {
      const status = await checkDeletion(receipt);
      if (status === 'pending') {
        toast.info('O aparelho ainda está sendo desvinculado.');
        return;
      }
      if (status === 'reconciliation') {
        toast.warning('A desvinculação requer revisão pelo responsável pelo servidor.');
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
            <p className="text-sm text-muted-foreground">
              {receipt.reconciliationRequired ? 'Desvinculação requer revisão' :
                receipt.operationId ? 'Desvinculação pendente' : 'Aguardando confirmação da exclusão'}
            </p>
            {receipt.reconciliationRequired && (
              <p className="text-sm text-muted-foreground">Peça ao responsável pelo servidor para revisar o recibo.</p>
            )}
          </div>
          <div className="flex flex-wrap gap-2">
            {!receipt.operationId && (
              <Button variant="outline" size="sm" disabled={checking !== undefined} onClick={() => {
                if (window.confirm('Limpar o acompanhamento neste navegador? Se o servidor aceitou o pedido, a exclusão pode continuar.')) {
                  try {
                    dismissUnconfirmedDeletion(receipt);
                  } catch {
                    toast.error('Não foi possível salvar a preferência neste navegador.');
                  }
                }
              }}>
                Limpar acompanhamento
              </Button>
            )}
            <Button variant="outline" size="sm" disabled={checking !== undefined} onClick={() => check(receipt)}>
              {checking === receipt.instanceId ? 'Verificando...' :
                !receipt.operationId ? 'Retomar exclusão' :
                  receipt.reconciliationRequired ? 'Consultar recibo' : 'Verificar desvinculação'}
            </Button>
          </div>
        </li>
      ))}
    </ul>
  );
}
