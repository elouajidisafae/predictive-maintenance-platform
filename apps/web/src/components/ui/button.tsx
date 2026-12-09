import { Slot } from "@radix-ui/react-slot"
import { cva, type VariantProps } from "class-variance-authority"
import { clsx } from "clsx"
import type { ComponentProps } from "react"
import { twMerge } from "tailwind-merge"

const buttonVariants = cva(
  "inline-flex min-h-10 items-center justify-center gap-2 rounded-lg px-4 text-sm font-semibold transition-colors focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[var(--rose-strong)] disabled:opacity-50",
  {
    variants: {
      variant: {
        default: "bg-[var(--rose-ink)] text-white hover:bg-[var(--rose-strong)]",
        outline: "border border-[var(--rose-border)] bg-white text-[var(--rose-ink)] hover:bg-[var(--rose-canvas)]",
        ghost: "text-[var(--rose-ink)] hover:bg-[var(--rose-canvas)] hover:text-[var(--rose-strong)]",
      },
    },
    defaultVariants: { variant: "default" },
  },
)

export function Button({
  className,
  variant,
  type = "button",
  asChild = false,
  ...props
}: ComponentProps<"button"> & VariantProps<typeof buttonVariants> & { asChild?: boolean }) {
  const Component = asChild ? Slot : "button"
  return (
    <Component
      data-slot="button"
      type={asChild ? undefined : type}
      className={twMerge(clsx(buttonVariants({ variant }), className))}
      {...props}
    />
  )
}
