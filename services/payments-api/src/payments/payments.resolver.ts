import { Args, ID, Mutation, Query, Resolver } from '@nestjs/graphql';
import { Payment } from './models/payment.model';
import { CreatePaymentInput } from './dto/create-payment.input';
import { PaymentsService } from './payments.service';

@Resolver(() => Payment)
export class PaymentsResolver {
  constructor(private readonly paymentsService: PaymentsService) {}

  @Mutation(() => Payment)
  async createPayment(@Args('input') input: CreatePaymentInput) {
    return this.paymentsService.createPayment(input);
  }

  @Query(() => Payment, { nullable: true })
  async payment(@Args('id', { type: () => ID }) id: string) {
    return this.paymentsService.findById(id);
  }

  @Query(() => [Payment])
  async payments() {
    return this.paymentsService.findAll();
  }
}
