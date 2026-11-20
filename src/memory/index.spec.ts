import { runKeyStoreContract } from '../tests/keyStoreContract.ts'
import { runStorageDriverContract } from '../tests/storageDriverContract.ts'
import { createMemoryStorage, memoryKeyStore } from './index.ts'

runStorageDriverContract('memory', () => createMemoryStorage())
runKeyStoreContract('memory', () => memoryKeyStore())
