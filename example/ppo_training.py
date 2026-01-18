import miniray
from miniray import remote, get, ActorProxy
from typing import List, Tuple
import random
import asyncio


@remote()
class EnvironmentActor:
    """Simulates an RL environment for rollouts."""

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.episode_count = 0

    def rollout(self, weights: bytes, num_steps: int) -> Tuple[List[float], List[float]]:
        """Perform a rollout and return rewards and log probabilities."""
        rewards = []
        log_probs = []

        for _ in range(num_steps):
            # Simulate action selection and environment step
            action_logp = self.rng.random()
            reward = self.rng.random()

            rewards.append(reward)
            log_probs.append(action_logp)

        self.episode_count += 1
        return rewards, log_probs

    def get_stats(self) -> dict:
        """Return environment statistics."""
        return {"episode_count": self.episode_count}


@remote(num_gpus=1)
class TrainerActor:
    """Parameter server that holds and updates model weights."""

    def __init__(self, lr: float) -> None:
        self.lr = lr
        self.weights = b"initial_weights"
        self.iteration = 0

    def get_weights(self) -> bytes:
        """Return current model weights."""
        return self.weights

    def apply_gradients(
            self,
            batches: List[Tuple[List[float], List[float]]]
    ) -> float:
        """Compute loss and update weights."""
        total_loss = 0.0

        for rewards, log_probs in batches:
            # Simplified loss computation
            episode_return = sum(rewards)
            loss = -episode_return / (len(log_probs) + 1e-6)
            total_loss += loss

        avg_loss = total_loss / len(batches)

        # Update weights (simplified)
        self.weights = f"weights_iter_{self.iteration}_loss_{avg_loss:.4f}".encode()
        self.iteration += 1

        return avg_loss


async def run_training(
        num_envs: int = 10,
        num_iterations: int = 100,
        steps_per_rollout: int = 128
) -> None:
    """Main training loop."""
    print(f"Starting PPO training with {num_envs} environments")

    # Create trainer actor
    trainer_handle = TrainerActor.remote(lr=0.001)
    trainer = ActorProxy(trainer_handle)

    # Create environment actors
    env_handles = [EnvironmentActor.remote(seed=i) for i in range(num_envs)]
    envs = [ActorProxy(h) for h in env_handles]

    print(f"Created {num_envs} environment actors and 1 trainer actor")

    for iteration in range(num_iterations):
        # Get current weights from trainer
        weights_ref = trainer.get_weights()
        weights = get([weights_ref])[0]

        # Perform rollouts in parallel
        rollout_refs = [
            env.rollout(weights=weights, num_steps=steps_per_rollout)
            for env in envs
        ]

        # Wait for all rollouts to complete
        batches = get(rollout_refs)

        # Send batches to trainer for gradient computation
        loss_ref = trainer.apply_gradients(batches=batches)
        loss = get([loss_ref])[0]

        if iteration % 10 == 0:
            print(f"Iteration {iteration}: loss = {loss:.4f}")

    print("Training complete!")

    # Get final stats
    stats_refs = [env.get_stats() for env in envs]
    stats = get(stats_refs)
    total_episodes = sum(s["episode_count"] for s in stats)
    print(f"Total episodes collected: {total_episodes}")


def main():
    """Entry point for the training example."""
    # Initialize miniray with distributed backend
    miniray.init(miniray.DistributedBackend(head_address="localhost:50051"))

    # Run training
    asyncio.run(run_training(num_envs=10, num_iterations=100))


if __name__ == "__main__":
    main()